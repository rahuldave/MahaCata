"""Access decisions.

The broker decides whether a run may use one URI in one mode, and returns a
grant. A grant names the decision, not a credential. Later brokers will read
profiles and identities. ``StubBroker`` checks an allow list and the
environment, and grants only a read-only snapshot of an input or a read of
one version of the run's experiment.

The modes:

- ``mounted_snapshot``: a read-only snapshot of an input, staged for the agent.
- ``pinned_read``: provrun reads one version of a catalog object itself, as it
  reads the run's experiment. The agent never sees it.
- ``mounted_readwrite``, ``retrieval`` and ``api`` are kept for later brokers;
  the stub grants none of them.

A run asks for its experiment before its run folder is made, so the broker
decides it with a ``RunScope``, which has the run's ID, org, domain,
environment and actor, and the run records the grant once it has opened.

The stub's rules:

- The URI, without its selector, must be in the allow list, or under a folder
  in it. An allow entry that ends with ``/`` is a folder.
- A URI with a selector, such as ``?at=branch:prod``, must be in the allow
  list with that same selector. A selector can name another branch, and in a
  logical scheme the branch is often the environment, so a selector that the
  list does not name could reach another environment.
- A logical URI has the form ``scheme://org/domain/env/...``. Its org and its
  environment must be those of the run.
- A physical URI, such as ``file:///...``, names no environment, so the stub
  grants one only in the dev environment. A scheme is physical if it names a
  store of the catalog, including one that the configuration adds, such as
  ``lakefs-acme`` in the example configuration.
"""

from __future__ import annotations

import re
import secrets
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from provcat import UriError, parse
from provevi import ProfilePolicy, ProveviError
from provevi.profiles import _check_model_uri_preread

from .errors import ProvrunError
from .secrets import SecretError, SecretLease, SecretsManager

if TYPE_CHECKING:
    from .context import RunContext

__all__ = [
    "AccessDenied",
    "Broker",
    "GRANTED_BY_RESOURCE_BROKER",
    "Grant",
    "RESOURCE_SCHEMES",
    "ResourceBroker",
    "RunScope",
    "StubBroker",
]

MODES = ("mounted_snapshot", "pinned_read", "mounted_readwrite", "retrieval", "api")
GRANTED_BY_STUB = ("mounted_snapshot", "pinned_read")
GRANTED_BY_RESOURCE_BROKER = ("mounted_snapshot", "pinned_read", "retrieval", "api")
RESOURCE_SCHEMES: frozenset[str] = frozenset(
    {"profile", "project", "app", "experiment", "agent", "model", "prompt", "skill", "mcp", "code+pkg", "image"}
)
_COMMIT_HEX = re.compile(r"[0-9a-f]{7,64}")
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")


class AccessDenied(ProvrunError):
    """A broker refused a request. The error holds the deny, as a grant."""

    def __init__(
        self,
        grant: Grant,  # The deny: a grant whose decision is "deny", with its reason
    ):
        super().__init__(f"access to {grant.uri} denied: {grant.reason}")
        self.grant = grant


@dataclass(frozen=True)
class Grant:
    """A broker's decision on one request for a URI in one mode.

    It names the decision, not a credential."""

    id: str  # The grant's ID, such as grant-0a1b2c3d4e5f, which the evidence records
    uri: str  # The URI asked for
    mode: str  # The access mode asked for, one of the modes the module lists
    decision: str  # "grant" or "deny"
    reason: str  # Why the broker decided so
    expires_at: str | None  # When a grant ends, as an ISO 8601 time; None for a deny, or a grant with no end
    policy: str  # The policy that decided, such as "stub"
    lease_id: str | None = None  # Optional redacted SecretLease ID when a host secret was leased
    lease_ref: str | None = None  # Optional credential_ref URI (never contains raw secret values)

    @property
    def granted(self) -> bool:
        """Return True when the broker decision is grant."""
        return self.decision == "grant"

    def as_dict(
        self,
    ) -> dict:  # The grant's ID, mode, decision, reason, expiry and policy, under the names the evidence uses
        "The grant as the data of an access_granted or access_denied event, with every field but the URI."
        data: dict[str, object] = {
            "grant_id": self.id,
            "mode": self.mode,
            "decision": self.decision,
            "reason": self.reason,
            "expires_at": self.expires_at,
            "policy": self.policy,
        }
        if self.lease_id is not None:
            data["lease_id"] = self.lease_id
        if self.lease_ref is not None:
            data["lease_ref"] = self.lease_ref
        return data


@dataclass(frozen=True)
class RunScope:
    """Who asks, for a request decided before the run opens.

    It has the fields of a RunContext that a broker reads."""

    run_id: str  # The ID that the run will have
    org: str  # The run's org
    domain: str  # The run's domain
    env: str  # The run's environment, such as dev or prod
    actor: str  # Who runs it


def _ext_uri_to_canonical_raw_ref(parsed_u: Any, clean_ref: str, *, mode: str) -> str:
    """Convert a canonical ``image://.../ext/...`` ParsedImageUri to a raw OCI ref, preserving ``?at=sha256:``."""
    from provcat import canonicalize_external_image_uri, validate_image_uri

    sel = parsed_u.selector
    if sel is not None and sel.kind != "sha256":
        raise ProvrunError(
            f"cannot auto-register {clean_ref!r} with selector '?at={sel}'; only '?at=sha256:<hex>' is supported"
        )
    repo_path = "/".join(parsed_u.repo)
    if parsed_u.name == "_digest":
        if sel is None:
            raise ProvrunError(f"cannot auto-register digest-only {clean_ref!r} without ?at=sha256:<hex>")
        raw_ref = f"{parsed_u.registry}/{repo_path}@sha256:{sel.value}"
    elif sel is not None:
        raw_ref = f"{parsed_u.registry}/{repo_path}:{parsed_u.name}@sha256:{sel.value}"
    else:
        raw_ref = f"{parsed_u.registry}/{repo_path}:{parsed_u.name}"
    canon_folder = validate_image_uri(
        canonicalize_external_image_uri(
            raw_ref,
            org=parsed_u.org,
            domain=parsed_u.domain,
            env=parsed_u.env,
            mode=mode,
        )
    ).folder_uri
    if canon_folder != parsed_u.folder_uri:
        raise ProvrunError(f"non-canonical external image URI {clean_ref!r}; use {canon_folder!r}")
    return raw_ref


def _preflight_auto_register(
    catalog: Any,
    raw_ref: str,
    *,
    canon_uri: str | None,
    reg_host: str,
    tenant_org: str | None,
    env: str,
    mode: str,
    profiles: Sequence[ProfilePolicy],
) -> tuple[str, ...]:
    """Enforce strict guard, mirror HTTP policy, and all stacked profiles before on-the-fly image auto-registration."""
    from .image_resolver import _check_registry_and_mirrors_http_policy, map_ref_to_mirror

    clean_mode = mode.strip().lower() if isinstance(mode, str) else ""
    if clean_mode not in ("lenient", "strict"):
        raise ProvrunError(f"invalid evidence mode {mode!r}; expected 'lenient' or 'strict'")
    if clean_mode == "strict" and (
        not profiles or not all(p.effective_image_auto_register(mode="strict") for p in profiles)
    ):
        raise ProvrunError("on-the-fly image auto-registration is forbidden in strict mode")
    reg_cfg = (catalog.registry_config(reg_host, tenant=tenant_org) if catalog is not None else None) or {}
    mirrors = tuple(
        dict.fromkeys(
            map_ref_to_mirror(raw_ref, str(m).strip())
            for m in (reg_cfg.get("mirrors") or ())
            if isinstance(m, str) and m.strip()
        )
    )
    _check_registry_and_mirrors_http_policy(catalog, reg_host, mirrors, tenant=tenant_org, env=env, mode=clean_mode)
    for prof in profiles:
        prof.check_uri_scheme("image")
        prof.check_image(
            canon_uri,
            raw_ref=raw_ref,
            origin="ext",
            source_kind="registry",
            resolved_ref=raw_ref,
            mirrors=mirrors,
            mode=clean_mode,
            auto_register=True,
        )
    return mirrors


class Broker(ABC):
    """Decides whether a run may use one URI in one mode.

    A broker defines ``decide``. ``request`` and ``record`` write the
    evidence around it; ``decide_early`` writes nothing. All three raise
    AccessDenied on a deny."""

    def request(
        self,
        ctx: RunContext,  # The run that asks
        uri: str,  # The URI it asks for
        mode: str,  # The access mode, one of the modes the module lists; another raises ValueError
        purpose: str = "",  # Why, such as the agent's name; access_requested records it
    ) -> Grant:  # The grant
        """Decide one request and write its evidence.

        It writes access_requested, then access_granted or access_denied.
        Raises AccessDenied on a deny."""
        _check_mode(mode)
        name = self.__class__.__name__
        ctx.recorder.emit("access_requested", name, refs=[uri], data={"mode": mode, "purpose": purpose})
        grant = self.decide(ctx, uri, mode, purpose)
        ctx.recorder.emit(
            "access_granted" if grant.granted else "access_denied", name, refs=[uri], data=grant.as_dict()
        )
        if not grant.granted:
            raise AccessDenied(grant)
        return grant

    def decide_early(
        self,
        scope: RunScope,  # Who asks, as the run will be once it opens
        uri: str,  # The URI asked for, such as the run's experiment
        mode: str,  # The access mode, one of the modes the module lists; another raises ValueError
        purpose: str = "",  # Why, such as "experiment"
    ) -> Grant:  # The grant
        """Decide one request before the run opens, and write nothing.

        Raises AccessDenied on a deny, and ValueError for a grant whose expiry
        is not an ISO 8601 time. The run writes the grant with ``record``. It
        calls decide with scope, so a broker's decide must read only the
        fields that a RunScope has; and it does not go through request, so a
        broker that changes request must change these two methods too."""
        _check_mode(mode)
        grant = self.decide(scope, uri, mode, purpose)  # type: ignore[arg-type]  # a RunScope has the fields read
        if not grant.granted:
            raise AccessDenied(grant)
        expiry(grant)  # a time that does not parse fails here, before the run opens
        return grant

    def record(
        self,
        ctx: RunContext,  # The run, now open
        grant: Grant,  # The decision that decide_early made: its grant, or the deny in its AccessDenied
        purpose: str = "",  # Why, as given to decide_early; access_requested records it
    ) -> None:  # Nothing
        """Write the evidence of a decision made before the run opened.

        The decision is a grant that decide_early gave, or the deny in the
        AccessDenied that it raised. A deny, and a grant that has expired since, are written as
        access_denied, and raise AccessDenied."""
        name = self.__class__.__name__
        ctx.recorder.emit("access_requested", name, refs=[grant.uri], data={"mode": grant.mode, "purpose": purpose})
        if not grant.granted:
            ctx.recorder.emit("access_denied", name, refs=[grant.uri], data=grant.as_dict())
            raise AccessDenied(grant)
        ends = expiry(grant)
        if ends is not None and ends <= datetime.now(UTC):
            grant = replace(
                grant, decision="deny", reason=f"the grant expired at {grant.expires_at}, before the run opened"
            )
            ctx.recorder.emit("access_denied", name, refs=[grant.uri], data=grant.as_dict())
            raise AccessDenied(grant)
        ctx.recorder.emit("access_granted", name, refs=[grant.uri], data=grant.as_dict())

    @abstractmethod
    def decide(
        self,
        ctx: RunContext | RunScope,  # The run's context, or a RunScope before the run opens
        uri: str,  # The URI asked for
        mode: str,  # The access mode asked for
        purpose: str,  # Why, as the caller gave it
    ) -> Grant:  # The decision, a grant or a deny; it writes nothing and raises nothing for a deny
        """Make the decision for one request, and write nothing."""

    @property
    def secrets_manager(self) -> SecretsManager | None:
        """Optional SecretsManager associated with this broker; None by default."""
        return None

    @property
    def active_profile(self) -> ProfilePolicy | None:
        """Optional ProfilePolicy currently enforced by this broker; None by default."""
        return None

    def effective_profiles(self) -> tuple[ProfilePolicy, ...]:  # Layered ProfilePolicy stack from outer to inner
        """Return every ProfilePolicy enforced by this broker (outer to inner)."""
        pol = self.active_profile
        return (pol,) if pol is not None else ()

    def allow_uris(
        self,
        uris: Iterable[str],  # Additional URIs or folder prefixes to permit on mutable dev brokers
    ) -> None:  # Base brokers ignore dynamic allow-list additions
        """Extend this broker's run-scoped allow list when supported; base implementation is a no-op."""

    def with_profile(
        self,
        profile: ProfilePolicy | None,  # Governance ProfilePolicy to enforce for the run
        *,
        secrets_manager: SecretsManager | None = None,  # Optional SecretsManager to bind alongside the profile
    ) -> Broker:  # A broker enforcing profile and optional secrets_manager on top of self
        """Return a broker that enforces ``profile`` and optional ``secrets_manager`` without mutating ``self``."""
        if profile is None and secrets_manager is None:
            return self
        return _ProfileBoundBroker(self, profile, secrets_manager=secrets_manager)

    def authorize_tool(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting tool usage
        tool_name: str,  # Logical tool name to check against active_profile
    ) -> Grant:  # Grant or deny decision for tool://<tool_name>
        """Authorize a named tool against ``active_profile`` without raising."""
        uri = f"tool://{tool_name}"
        policy = self.__class__.__name__
        if self.active_profile is not None:
            try:
                self.active_profile.check_tool(tool_name)
            except ProveviError as exc:
                return Grant(f"grant-{secrets.token_hex(6)}", uri, "api", "deny", str(exc), None, policy)
        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        return Grant(f"grant-{secrets.token_hex(6)}", uri, "api", "grant", "tool allowed", expires, policy)

    def authorize_model(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting model access
        model_ref: str,  # Model identifier or model:// catalog URI
        *,
        backend: str | None = None,  # Optional backend name to validate against active_profile
        credential_ref: str | None = None,  # Optional credential_ref resolved via secrets_manager
        resolved_model_id: str | None = None,  # Optional resolved backend model ID for model:// manifests
        pinned_model_uri: str | None = None,  # Optional pinned model:// URI returned by ModelResolver
        extra_model_ids: Sequence[str] = (),  # Optional additional provider-prefixed IDs to check
    ) -> tuple[Grant, SecretLease | None]:  # (Grant, optional SecretLease when credential_ref was leased)
        """Authorize a model, optional backend, and optional credential_ref before invoking it."""
        uri = model_ref if "://" in model_ref else f"model-id://{model_ref}"
        policy = self.__class__.__name__
        if self.active_profile is not None:
            try:
                if model_ref.startswith("model://"):
                    self.active_profile.check_uri_scheme("model")
                    _check_model_uri_preread(self.active_profile, model_ref)
                if backend is not None:
                    self.active_profile.check_backend(backend)
                self.active_profile.check_model(
                    model_ref,
                    resolved_model_id=resolved_model_id,
                    pinned_model_uri=pinned_model_uri,
                    extra_model_ids=extra_model_ids,
                )
            except ProveviError as exc:
                return Grant(f"grant-{secrets.token_hex(6)}", uri, "pinned_read", "deny", str(exc), None, policy), None
        if model_ref.startswith("model://"):
            uri_grant = self.decide(ctx, model_ref, "pinned_read", "model")
            if not uri_grant.granted:
                return uri_grant, None
        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        if credential_ref is not None:
            sm = self.secrets_manager
            if sm is not None:
                try:
                    lease = sm.resolve(credential_ref)
                except SecretError as exc:
                    return (
                        Grant(
                            f"grant-{secrets.token_hex(6)}",
                            uri,
                            "pinned_read",
                            "deny",
                            f"credential resolution failed: {exc}",
                            None,
                            policy,
                        ),
                        None,
                    )
                return (
                    Grant(
                        f"grant-{secrets.token_hex(6)}",
                        uri,
                        "pinned_read",
                        "grant",
                        "model and credential lease authorized",
                        expires,
                        policy,
                        lease_id=lease.lease_id,
                        lease_ref=lease.ref,
                    ),
                    lease,
                )
            if self.active_profile is not None:
                return (
                    Grant(
                        f"grant-{secrets.token_hex(6)}",
                        uri,
                        "pinned_read",
                        "deny",
                        "no SecretsManager configured for credential_ref",
                        None,
                        policy,
                    ),
                    None,
                )
        return (
            Grant(f"grant-{secrets.token_hex(6)}", uri, "pinned_read", "grant", "model allowed", expires, policy),
            None,
        )

    def authorize_container_image(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting container image access
        image_ref: str,  # Cataloged image:// URI or raw OCI image reference
        *,
        catalog: Any = None,  # Optional provcat Catalog resolving image:// and registries:
        env: str | None = None,  # Optional environment override (defaults to ctx.env)
        code_uri: str | None = None,  # Optional owning code+pkg:// URI
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
        secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager override
        auto_register: bool = False,  # Whether to allow on-the-fly auto-registration on catalog miss
    ) -> tuple[Grant, Any, SecretLease | None]:  # (Grant, ImageManifest | None, SecretLease | None)
        """Authorize a container image (``image://`` or raw OCI ref) and lease its host registry credential."""
        from provcat import ConfigError, ImageNotFoundError, ProvcatError, read_image, validate_image_uri

        from .image_resolver import ImageResolver, resolve_registry_host

        clean_ref = image_ref.strip() if isinstance(image_ref, str) else ""
        mode = mode.strip().lower() if isinstance(mode, str) else ""
        uri = clean_ref if "://" in clean_ref else f"oci://{clean_ref}"
        policy_name = self.__class__.__name__
        eff_env = env or getattr(ctx, "env", "dev")
        eff_sm = secrets_manager if secrets_manager is not None else self.secrets_manager
        profiles = self.effective_profiles()

        def _deny(reason: str) -> tuple[Grant, Any, SecretLease | None]:
            """Build a denied container-image Grant tuple with no manifest or lease."""
            return (
                Grant(f"grant-{secrets.token_hex(6)}", uri, "pinned_read", "deny", reason, None, policy_name),
                None,
                None,
            )

        if not clean_ref:
            return _deny("container image reference must be non-empty")
        if mode not in ("lenient", "strict"):
            return _deny(f"invalid evidence mode {mode!r}; expected 'lenient' or 'strict'")

        manifest = None
        reg_host: str | None = None
        cred_ref: str | None = None
        tenant_org = getattr(ctx, "org", None)

        if clean_ref.startswith("image://"):
            try:
                parsed_u = validate_image_uri(clean_ref)
            except ConfigError as exc:
                return _deny(str(exc))
            ctx_org = tenant_org
            img_tenant = ctx_org or parsed_u.org
            img_http_env = eff_env if (eff_env != "dev" or parsed_u.env == "dev") else parsed_u.env
            for prof in profiles:
                try:
                    prof.check_uri_scheme("image")
                    prof.check_image(parsed_u.uri, origin=parsed_u.origin, mode=mode)
                except ProveviError as exc:
                    return _deny(str(exc))
            uri_grant = self.decide(ctx, parsed_u.uri, "pinned_read", "image")
            if not uri_grant.granted:
                return uri_grant, None, None
            if catalog is None:
                return _deny(f"catalog is required to resolve {clean_ref!r}")
            try:
                manifest = read_image(catalog, clean_ref, mode=mode)
            except ImageNotFoundError as exc:
                if auto_register and parsed_u.origin == "ext" and parsed_u.registry and parsed_u.repo:
                    if not ctx_org or parsed_u.org != ctx_org:
                        return _deny(
                            f"cannot auto-register cross-tenant external image {clean_ref!r} "
                            f"for org {parsed_u.org!r} from run org {ctx_org!r}"
                        )
                    ctx_domain = getattr(ctx, "domain", None)
                    if not isinstance(ctx_domain, str) or not ctx_domain.strip():
                        return _deny(f"cannot auto-register external image {clean_ref!r} without a run domain")
                    try:
                        raw_ext_ref = _ext_uri_to_canonical_raw_ref(parsed_u, clean_ref, mode=mode)
                        _preflight_auto_register(
                            catalog,
                            raw_ext_ref,
                            canon_uri=parsed_u.uri,
                            reg_host=parsed_u.registry,
                            tenant_org=img_tenant,
                            env=img_http_env,
                            mode=mode,
                            profiles=profiles,
                        )
                    except (ProvcatError, ProvrunError, ProveviError) as pre_exc:
                        return _deny(str(pre_exc))
                    ambient_ok = (
                        all(p.ambient_credentials_allowed for p in profiles) if profiles else (mode != "strict")
                    )
                    try:
                        manifest = ImageResolver().auto_register_external_image(
                            catalog,
                            raw_ext_ref,
                            org=parsed_u.org,
                            domain=parsed_u.domain,
                            env=parsed_u.env,
                            mode=mode,
                            policies=profiles,
                            secrets_manager=eff_sm,
                            ambient_credentials_allowed=ambient_ok,
                        )
                    except (ProvcatError, ProvrunError, ProveviError) as reg_exc:
                        return _deny(f"auto-registration failed for {clean_ref!r}: {reg_exc}")
                else:
                    return _deny(f"cannot read image manifest {clean_ref!r}: {exc}")
            except ProvcatError as exc:
                return _deny(f"cannot read image manifest {clean_ref!r}: {exc}")
            from .image_resolver import _effective_registry_host, _strip_tag_and_digest, map_ref_to_mirror

            if manifest.source.kind == "registry":
                try:
                    reg_host = _effective_registry_host(manifest.source)
                except ProvrunError as exc:
                    return _deny(str(exc))
                base_no_tag = _strip_tag_and_digest(manifest.source.ref)
                resolved_ref = f"{base_no_tag}@{manifest.digest}" if manifest.digest else manifest.source.ref
            else:
                reg_host = None
                resolved_ref = None
            try:
                reg_cfg = (
                    catalog.registry_config(reg_host, tenant=img_tenant)
                    if (reg_host is not None and catalog is not None)
                    else None
                ) or {}
            except ProvcatError as exc:
                return _deny(str(exc))
            all_mirrors: list[str] = []
            if manifest.source.kind == "registry":
                for m in manifest.source.mirrors:
                    mapped = map_ref_to_mirror(manifest.source.ref, m, digest=manifest.digest)
                    if mapped not in all_mirrors:
                        all_mirrors.append(mapped)
                for m in reg_cfg.get("mirrors") or ():
                    if isinstance(m, str) and m.strip():
                        mapped = map_ref_to_mirror(manifest.source.ref, m.strip(), digest=manifest.digest)
                        if mapped not in all_mirrors:
                            all_mirrors.append(mapped)
            for prof in profiles:
                try:
                    prof.check_image(
                        manifest.pinned_uri or parsed_u.uri,
                        origin=parsed_u.origin,
                        source_kind=manifest.source.kind,
                        resolved_ref=resolved_ref,
                        mirrors=all_mirrors,
                        mode=mode,
                    )
                except ProveviError as exc:
                    return _deny(str(exc))
            if manifest.source.kind == "registry":
                from .image_resolver import _check_registry_and_mirrors_http_policy

                try:
                    _check_registry_and_mirrors_http_policy(
                        catalog, reg_host or "", all_mirrors, tenant=img_tenant, env=img_http_env, mode=mode
                    )
                except (ProvrunError, ProvcatError) as exc:
                    return _deny(str(exc))
                cred_ref = manifest.source.credential_ref or reg_cfg.get("credential_ref")
        else:
            from provcat import canonicalize_external_image_uri

            from .code_pkg import _validate_oci_image_ref
            from .docker_orchestrator import extract_image_digest
            from .image_resolver import _effective_registry_host, _strip_tag_and_digest, map_ref_to_mirror

            try:
                clean_ref = _validate_oci_image_ref(clean_ref, field_name="container_image")
            except ProvrunError as exc:
                return _deny(str(exc))
            if mode == "strict" and not auto_register and extract_image_digest(clean_ref) is None:
                return _deny(
                    f"strict mode requires a SHA-256 digest-pinned container image (@sha256:...); got {clean_ref!r}"
                )
            reg_host = resolve_registry_host(clean_ref)
            try:
                reg_cfg = (catalog.registry_config(reg_host, tenant=tenant_org) if catalog is not None else None) or {}
            except ProvcatError as exc:
                return _deny(str(exc))
            mirrors = [
                map_ref_to_mirror(clean_ref, str(m).strip())
                for m in (reg_cfg.get("mirrors") or ())
                if isinstance(m, str) and m.strip()
            ]
            from .image_resolver import _check_registry_and_mirrors_http_policy

            try:
                _check_registry_and_mirrors_http_policy(
                    catalog, reg_host, mirrors, tenant=tenant_org, env=eff_env, mode=mode
                )
            except (ProvrunError, ProvcatError) as exc:
                return _deny(str(exc))
            if auto_register:
                if catalog is None or not tenant_org or not getattr(ctx, "domain", None):
                    return _deny("auto_register requires catalog, org, and domain")
                try:
                    canon_uri = canonicalize_external_image_uri(
                        clean_ref,
                        org=tenant_org,
                        domain=ctx.domain,
                        env=eff_env,
                        mode=mode,
                    )
                    _preflight_auto_register(
                        catalog,
                        clean_ref,
                        canon_uri=canon_uri,
                        reg_host=reg_host,
                        tenant_org=tenant_org,
                        env=eff_env,
                        mode=mode,
                        profiles=profiles,
                    )
                except (ProvcatError, ProvrunError, ProveviError) as exc:
                    return _deny(str(exc))
                auto_grant = self.decide(ctx, canon_uri, "pinned_read", "image")
                if not auto_grant.granted:
                    return auto_grant, None, None
                ambient_ok = all(p.ambient_credentials_allowed for p in profiles) if profiles else (mode != "strict")
                try:
                    resolver = ImageResolver()
                    manifest = resolver.auto_register_external_image(
                        catalog,
                        clean_ref,
                        org=tenant_org,
                        domain=ctx.domain,
                        env=eff_env,
                        mode=mode,
                        policies=profiles,
                        secrets_manager=eff_sm,
                        ambient_credentials_allowed=ambient_ok,
                    )
                except (ProvrunError, ProveviError, ProvcatError) as exc:
                    return _deny(f"auto-registration failed for {clean_ref!r}: {exc}")
                # Re-validate the returned (possibly pre-existing) manifest against all active profiles and registries:.
                if manifest.source.kind == "registry":
                    try:
                        reg_host = _effective_registry_host(manifest.source)
                    except ProvrunError as exc:
                        return _deny(str(exc))
                    try:
                        reg_cfg = catalog.registry_config(reg_host, tenant=tenant_org) or {}
                    except ProvcatError as exc:
                        return _deny(str(exc))
                    base_no_tag = _strip_tag_and_digest(manifest.source.ref)
                    m_resolved_ref: str | None = (
                        f"{base_no_tag}@{manifest.digest}" if manifest.digest else manifest.source.ref
                    )
                    m_mirrors = list(
                        dict.fromkeys(
                            [
                                *(
                                    map_ref_to_mirror(manifest.source.ref, m, digest=manifest.digest)
                                    for m in manifest.source.mirrors
                                ),
                                *(
                                    map_ref_to_mirror(manifest.source.ref, str(m).strip(), digest=manifest.digest)
                                    for m in (reg_cfg.get("mirrors") or ())
                                    if isinstance(m, str) and m.strip()
                                ),
                            ]
                        )
                    )
                    try:
                        _check_registry_and_mirrors_http_policy(
                            catalog, reg_host, m_mirrors, tenant=tenant_org, env=eff_env, mode=mode
                        )
                    except (ProvrunError, ProvcatError) as exc:
                        return _deny(str(exc))
                    cred_ref = manifest.source.credential_ref or reg_cfg.get("credential_ref")
                else:
                    reg_host = None
                    m_resolved_ref = None
                    m_mirrors = []
                    cred_ref = None
                for prof in profiles:
                    try:
                        prof.check_image(
                            manifest.pinned_uri or manifest.uri,
                            origin=manifest.origin,
                            source_kind=manifest.source.kind,
                            resolved_ref=m_resolved_ref,
                            mirrors=m_mirrors,
                            mode=mode,
                        )
                    except ProveviError as exc:
                        return _deny(str(exc))
                uri = manifest.pinned_uri or manifest.uri
            else:
                for prof in profiles:
                    try:
                        prof.check_image(
                            raw_ref=clean_ref,
                            source_kind="registry",
                            resolved_ref=clean_ref,
                            mirrors=mirrors,
                            mode=mode,
                            auto_register=False,
                        )
                    except ProveviError as exc:
                        return _deny(str(exc))
                cred_ref = reg_cfg.get("credential_ref")

        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        if cred_ref is not None:
            if eff_sm is None:
                return _deny(f"no SecretsManager configured for registry credential_ref {cred_ref!r}")
            try:
                lease = eff_sm.resolve(str(cred_ref))
            except SecretError as exc:
                return _deny(f"registry credential resolution failed: {exc}")
            return (
                Grant(
                    f"grant-{secrets.token_hex(6)}",
                    uri,
                    "pinned_read",
                    "grant",
                    "container image and registry lease authorized",
                    expires,
                    policy_name,
                    lease_id=lease.lease_id,
                    lease_ref=lease.ref,
                ),
                manifest,
                lease,
            )

        return (
            Grant(
                f"grant-{secrets.token_hex(6)}",
                uri,
                "pinned_read",
                "grant",
                "container image authorized",
                expires,
                policy_name,
            ),
            manifest,
            None,
        )

    def authorize_mcp(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting MCP access
        mcp_uri: str,  # Logical mcp://org/domain/env/name URI to authorize
        *,
        mode: str = "api",  # Access mode: "api" or "retrieval"
        tool_name: str | None = None,  # Optional MCP tool name to authorize via authorize_tool
        purpose: str = "mcp",  # Caller purpose label recorded when deciding access
    ) -> Grant:  # Grant or deny decision for the MCP endpoint and optional tool
        """Authorize an MCP server URI (and optional tool name) against scope, profile, and broker policy."""
        policy = self.__class__.__name__
        try:
            u = parse(mcp_uri)
        except UriError as exc:
            return Grant(f"grant-{secrets.token_hex(6)}", mcp_uri, mode, "deny", f"invalid URI: {exc}", None, policy)
        if u.scheme != "mcp":
            return Grant(
                f"grant-{secrets.token_hex(6)}",
                mcp_uri,
                mode,
                "deny",
                f"expected mcp:// URI, got scheme {u.scheme!r}",
                None,
                policy,
            )
        if mode not in {"api", "retrieval"}:
            return Grant(
                f"grant-{secrets.token_hex(6)}",
                mcp_uri,
                mode,
                "deny",
                f"mcp:// URIs require mode 'api' or 'retrieval', not {mode}",
                None,
                policy,
            )
        mcp_err = check_mcp_uri(u, ctx, self.active_profile)
        if mcp_err is not None:
            return Grant(f"grant-{secrets.token_hex(6)}", mcp_uri, mode, "deny", mcp_err, None, policy)
        if mode == "api" and self.active_profile is not None and self.active_profile.db_read_only:
            return Grant(
                f"grant-{secrets.token_hex(6)}",
                mcp_uri,
                mode,
                "deny",
                "profile enforces db_read_only; mutating MCP mode 'api' is denied",
                None,
                policy,
            )
        grant = self.decide(ctx, mcp_uri, mode, purpose)
        if not grant.granted:
            return grant
        if tool_name is not None:
            tool_grant = self.authorize_tool(ctx, tool_name)
            if not tool_grant.granted:
                return tool_grant
        return grant


def expiry(grant: Grant) -> datetime | None:
    """When grant expires, or None if it does not. A time with no time zone
    is in UTC. Raises ValueError for one that is not an ISO 8601 time."""
    if grant.expires_at is None:
        return None
    try:
        ends = datetime.fromisoformat(grant.expires_at)
    except (TypeError, ValueError):
        raise ValueError(f"the grant's expires_at {grant.expires_at!r} is not an ISO 8601 time") from None
    return ends if ends.tzinfo is not None else ends.replace(tzinfo=UTC)


def _check_mode(mode: str) -> None:
    """Raise ValueError when mode is not one of MODES."""
    if mode not in MODES:
        raise ValueError(f"access mode must be one of {MODES}, not {mode!r}")


class StubBroker(Broker):
    """A broker that checks an allow list and the environment.

    It follows the rules the module lists, and grants only mounted_snapshot
    and pinned_read."""

    def __init__(
        self,
        allow: Iterable[str],  # The URIs, and the folders, ending in /, that a run may read
        *,
        physical_schemes: Iterable[str],  # The schemes that name a store of the catalog, such as catalog.stores.keys()
        ttl: timedelta = timedelta(hours=1),  # How long a grant lasts
    ):
        # physical_schemes has no default: it must be the stores of the catalog, for
        # example catalog.stores.keys(), so that a configured store such as local-s3
        # counts as physical and not as a logical scheme.
        self.allow = [a for a in allow]
        self.physical = set(physical_schemes)
        self.ttl = ttl

    def allow_uris(
        self,
        uris: Iterable[str],  # Additional URIs or folder prefixes to permit for this run
    ) -> None:  # Appends entries to self.allow
        """Append additional URIs to the stub broker's allow list."""
        self.allow.extend(uris)

    def _allowed(self, plain: str) -> bool:
        """Return True when plain matches an entry or folder prefix in the allow list."""
        for entry in self.allow:
            raw_plain = str(parse(entry).without_selector())
            is_scheme_prefix = entry.endswith("://") and not entry.endswith(":///")
            entry_plain = raw_plain if is_scheme_prefix else (raw_plain + ("/" if entry.endswith("/") else ""))
            if (is_scheme_prefix or entry_plain.endswith("/")) and plain.startswith(entry_plain):
                return True
            if plain == entry_plain:
                return True
        return False

    def decide(
        self,
        ctx: RunContext | RunScope,  # The run's context, or a RunScope before the run opens; the stub reads env and org
        uri: str,  # The URI asked for
        mode: str,  # The access mode asked for; the stub grants only mounted_snapshot and pinned_read
        purpose: str,  # Why, as the caller gave it; the stub does not read it
    ) -> Grant:  # A grant with policy "stub", which ends after ttl, or a deny that says why
        "Decide one request by the stub's rules, which the module lists."

        def answer(ok: bool, reason: str) -> Grant:
            """Build a Grant or deny record with a fresh ID and optional expiry."""
            expires = (datetime.now(UTC) + self.ttl).isoformat(timespec="seconds") if ok else None
            return Grant(f"grant-{secrets.token_hex(6)}", uri, mode, "grant" if ok else "deny", reason, expires, "stub")

        u = parse(uri)
        if mode not in GRANTED_BY_STUB:
            return answer(False, f"the stub broker grants only {' and '.join(GRANTED_BY_STUB)}, not {mode}")
        if u.selector is not None:
            is_sha256_pin = (
                u.scheme == "image"
                and u.selector.kind == "sha256"
                and _SHA256_HEX.fullmatch(u.selector.value) is not None
            )
            exact_sel = any(parse(entry) == u for entry in self.allow if "?at=" in entry)
            if not exact_sel and not (is_sha256_pin and self._allowed(str(u.without_selector()))):
                return answer(
                    False,
                    f"the selector ?at={u.selector} is not in the allow list; "
                    "a selector can name another branch or environment",
                )
        elif not self._allowed(str(u.without_selector())):
            return answer(False, "the URI is not in the allow list of the run")
        if u.scheme in self.physical:
            if ctx.env != "dev":
                return answer(
                    False,
                    f"a physical {u.scheme} URI names no environment; "
                    f"the stub grants one only in dev, and the run is in {ctx.env}",
                )
            return answer(True, "in the allow list; physical URI in dev")
        if len(u.segments) < 2:
            return answer(False, "a logical URI needs the form scheme://org/domain/env/...")
        if u.authority != ctx.org:
            return answer(False, f"the URI is of org {u.authority}, and the run is of org {ctx.org}")
        if u.segments[1] != ctx.env:
            return answer(False, f"the URI is in environment {u.segments[1]}, and the run is in {ctx.env}")
        return answer(True, "in the allow list; org and environment match")


def check_mcp_uri(
    u: Any,  # Parsed provcat Uri with scheme == "mcp"
    ctx: RunContext | RunScope,  # RunContext or RunScope providing org and env boundaries
    profile: ProfilePolicy | None = None,  # Optional ProfilePolicy enforcing allowed_mcp_servers
) -> str | None:  # Denial reason string, or None when valid and allowed
    """Validate canonical 4-segment mcp://org/domain/env/name shape, org/env scope and ProfilePolicy."""
    if not u.authority or len(u.segments) != 3 or any(not seg for seg in u.segments):
        return "mcp:// URI must have form mcp://org/domain/env/name"
    if "%" in u.authority or any("%" in seg for seg in u.segments):
        return "mcp:// URI segments must not contain percent-encoding"
    if u.authority != ctx.org:
        return f"org {u.authority!r} is not this run's org {ctx.org!r}"
    mcp_uri = str(u.without_selector()).rstrip("/")
    if u.segments[1] != ctx.env:
        if profile is None or not profile.allows_cross_env_mcp(mcp_uri):
            return f"env {u.segments[1]!r} is not this run's env {ctx.env!r}"
    if profile is not None:
        try:
            profile.check_uri_scheme("mcp", mcp_server=u.segments[2], mcp_uri=mcp_uri)
        except ProveviError as exc:
            return str(exc)
    return None


class ResourceBroker(Broker):
    """Profile-aware broker authorizing catalog URIs, MCP endpoints, tools and model credentials before reads."""

    def __init__(
        self,
        allow: Iterable[str] = (),  # URIs and folder prefixes (ending in /) allowed for this run
        *,
        physical_schemes: Iterable[str] = (),  # Catalog store schemes such as catalog.stores.keys()
        profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy enforced on every decision
        secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager for model/MCP credential_ref
        ttl: timedelta = timedelta(hours=1),  # Grant lifetime
    ) -> None:
        self.allow = [a for a in allow]
        self.physical = set(physical_schemes)
        self.profile = profile
        self._secrets_manager = secrets_manager
        self.ttl = ttl

    @property
    def secrets_manager(self) -> SecretsManager | None:
        """Return the SecretsManager configured on this broker, if any."""
        return self._secrets_manager

    @property
    def active_profile(self) -> ProfilePolicy | None:
        """Return the compiled ProfilePolicy enforced by this broker, if any."""
        return self.profile

    def allow_uris(
        self,
        uris: Iterable[str],  # Additional URIs or folder prefixes to permit for this run
    ) -> None:  # Appends entries to self.allow
        """Append additional URIs to the resource broker's allow list."""
        self.allow.extend(uris)

    def with_profile(
        self,
        profile: ProfilePolicy | None,  # Governance ProfilePolicy to bind for the run
        *,
        secrets_manager: SecretsManager | None = None,  # Optional SecretsManager to bind alongside the profile
    ) -> Broker:  # ResourceBroker or wrapped broker enforcing the requested profile
        """Return a broker enforcing ``profile`` without mutating ``self``."""
        if profile is None and secrets_manager is None:
            return self
        if self.profile is None and (
            secrets_manager is None or self._secrets_manager is None or self._secrets_manager is secrets_manager
        ):
            return ResourceBroker(
                self.allow,
                physical_schemes=self.physical,
                profile=profile,
                secrets_manager=secrets_manager if secrets_manager is not None else self._secrets_manager,
                ttl=self.ttl,
            )
        return _ProfileBoundBroker(self, profile, secrets_manager=secrets_manager)

    def _allowed(self, plain: str) -> bool:
        """Return True when plain matches a selectorless entry or folder prefix in the allow list."""
        for entry in self.allow:
            try:
                parsed = parse(entry)
            except UriError:
                continue
            if parsed.selector is not None:
                continue
            raw_plain = str(parsed)
            is_scheme_prefix = entry.endswith("://") and not entry.endswith(":///")
            entry_plain = raw_plain if is_scheme_prefix else (raw_plain + ("/" if entry.endswith("/") else ""))
            if (is_scheme_prefix or entry_plain.endswith("/")) and plain.startswith(entry_plain):
                return True
            if plain == entry_plain:
                return True
        return False

    def _make_grant(
        self,
        uri: str,
        mode: str,
        ok: bool,
        reason: str,
        *,
        lease_id: str | None = None,
        lease_ref: str | None = None,
    ) -> Grant:
        """Construct a Grant or deny record under policy resource_broker."""
        expires = (datetime.now(UTC) + self.ttl).isoformat(timespec="seconds") if ok else None
        return Grant(
            f"grant-{secrets.token_hex(6)}",
            uri,
            mode,
            "grant" if ok else "deny",
            reason,
            expires,
            "resource_broker",
            lease_id=lease_id,
            lease_ref=lease_ref,
        )

    def decide(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope providing org and env
        uri: str,  # Resource URI to authorize before reading
        mode: str,  # Requested access mode
        purpose: str,  # Caller purpose label such as model, prompt, profile, input or mcp
    ) -> Grant:  # Grant or deny decision under policy resource_broker
        """Authorize uri against mode, ProfilePolicy, allow list and org/env boundaries."""
        if mode not in GRANTED_BY_RESOURCE_BROKER:
            return self._make_grant(
                uri, mode, False, f"ResourceBroker grants only {', '.join(GRANTED_BY_RESOURCE_BROKER)}, not {mode}"
            )
        try:
            u = parse(uri)
        except UriError as exc:
            return self._make_grant(uri, mode, False, f"invalid URI: {exc}")

        if u.scheme == "mcp":
            mcp_err = check_mcp_uri(u, ctx, self.profile)
            if mcp_err is not None:
                return self._make_grant(uri, mode, False, mcp_err)
            if mode not in {"api", "retrieval"}:
                return self._make_grant(uri, mode, False, f"mcp:// URIs require mode 'api' or 'retrieval', not {mode}")
            if mode == "api" and self.profile is not None and self.profile.db_read_only:
                return self._make_grant(
                    uri, mode, False, "profile enforces db_read_only; mutating MCP mode 'api' is denied"
                )
        elif self.profile is not None:
            try:
                self.profile.check_uri_scheme(u.scheme)
                if u.scheme == "model":
                    _check_model_uri_preread(self.profile, uri)
            except ProveviError as exc:
                return self._make_grant(uri, mode, False, str(exc))

        if u.selector is not None:
            is_immutable_pin = (
                (u.selector.kind == "commit" and _COMMIT_HEX.fullmatch(u.selector.value) is not None)
                or (u.selector.kind == "version" and bool(u.selector.value))
                or (
                    u.scheme == "image"
                    and u.selector.kind == "sha256"
                    and _SHA256_HEX.fullmatch(u.selector.value) is not None
                )
            )
            exact_match = any("?at=" in entry and parse(entry) == u for entry in self.allow if _is_valid_uri(entry))
            if not exact_match and not (is_immutable_pin and self._allowed(str(u.without_selector()))):
                return self._make_grant(
                    uri,
                    mode,
                    False,
                    f"the selector ?at={u.selector} is not in the allow list",
                )
        elif not self._allowed(str(u.without_selector())):
            return self._make_grant(uri, mode, False, "the URI is not in the allow list of the run")

        if u.scheme in self.physical:
            if ctx.env != "dev":
                return self._make_grant(
                    uri,
                    mode,
                    False,
                    f"physical {u.scheme} URI is allowed only in dev, not {ctx.env}",
                )
            return self._make_grant(uri, mode, True, "allowed by resource broker (physical URI in dev)")

        if u.scheme == "mcp":
            return self._make_grant(uri, mode, True, "allowed by resource broker")
        if len(u.segments) < 2:
            return self._make_grant(uri, mode, False, "logical URI must have form scheme://org/domain/env/...")
        if u.authority != ctx.org:
            return self._make_grant(uri, mode, False, f"URI org {u.authority!r} does not match run org {ctx.org!r}")
        if u.segments[1] != ctx.env:
            return self._make_grant(uri, mode, False, f"URI env {u.segments[1]!r} does not match run env {ctx.env!r}")
        return self._make_grant(uri, mode, True, "allowed by resource broker")

    def authorize_tool(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting tool usage
        tool_name: str,  # Tool name to check against ProfilePolicy
    ) -> Grant:  # Grant or deny decision for tool://<tool_name>
        """Authorize a named tool against ProfilePolicy without raising."""
        uri = f"tool://{tool_name}"
        if self.profile is not None:
            try:
                self.profile.check_tool(tool_name)
            except ProveviError as exc:
                return self._make_grant(uri, "api", False, str(exc))
        return self._make_grant(uri, "api", True, "tool allowed by resource broker")

    def authorize_model(
        self,
        ctx: RunContext | RunScope,  # RunContext or RunScope requesting model access
        model_ref: str,  # Model identifier or model:// catalog URI
        *,
        backend: str | None = None,  # Optional backend name to validate against ProfilePolicy
        credential_ref: str | None = None,  # Optional credential_ref resolved via host SecretsManager
        resolved_model_id: str | None = None,  # Optional resolved backend model ID for model:// manifests
        pinned_model_uri: str | None = None,  # Optional pinned model:// URI returned by ModelResolver
        extra_model_ids: Sequence[str] = (),  # Optional additional provider-prefixed IDs to check
    ) -> tuple[Grant, SecretLease | None]:  # (Grant, optional SecretLease when credential_ref was leased)
        """Authorize a model (and optional backend and credential_ref) before invoking it."""
        uri = model_ref if "://" in model_ref else f"model-id://{model_ref}"
        if self.profile is not None:
            try:
                if backend is not None:
                    self.profile.check_backend(backend)
                self.profile.check_model(
                    model_ref,
                    resolved_model_id=resolved_model_id,
                    pinned_model_uri=pinned_model_uri,
                    extra_model_ids=extra_model_ids,
                )
            except ProveviError as exc:
                return self._make_grant(uri, "pinned_read", False, str(exc)), None

        if model_ref.startswith("model://"):
            uri_grant = self.decide(ctx, model_ref, "pinned_read", "model")
            if not uri_grant.granted:
                return uri_grant, None

        if credential_ref is not None:
            if self.secrets_manager is None:
                return self._make_grant(
                    uri, "pinned_read", False, "no SecretsManager configured for credential_ref"
                ), None
            try:
                lease = self.secrets_manager.resolve(credential_ref)
            except SecretError as exc:
                return self._make_grant(uri, "pinned_read", False, f"credential resolution failed: {exc}"), None
            return (
                self._make_grant(
                    uri,
                    "pinned_read",
                    True,
                    "model and credential lease authorized",
                    lease_id=lease.lease_id,
                    lease_ref=lease.ref,
                ),
                lease,
            )
        return self._make_grant(uri, "pinned_read", True, "model allowed by resource broker"), None


def _is_valid_uri(raw: str) -> bool:
    """Return True when raw parses as a valid provcat URI."""
    try:
        parse(raw)
        return True
    except UriError:
        return False


class _ProfileBoundBroker(Broker):
    """Wraps a caller-supplied Broker so ProfilePolicy and SecretsManager rules always apply before reads."""

    def __init__(
        self,
        inner: Broker,
        profile: ProfilePolicy | None,
        *,
        secrets_manager: SecretsManager | None = None,
    ) -> None:
        self.inner = inner
        self.profile = profile
        self._secrets_manager = secrets_manager

    @property
    def secrets_manager(self) -> SecretsManager | None:
        """Return the effective SecretsManager for this run."""
        if self._secrets_manager is not None:
            return self._secrets_manager
        return self.inner.secrets_manager

    @property
    def active_profile(self) -> ProfilePolicy | None:
        """Return the bound ProfilePolicy, or the inner broker's active_profile."""
        return self.profile if self.profile is not None else self.inner.active_profile

    def effective_profiles(self) -> tuple[ProfilePolicy, ...]:  # Layered ProfilePolicy stack from outer to inner
        """Return this broker's ProfilePolicy layered ahead of inner effective profiles."""
        inner = self.inner.effective_profiles()
        return (self.profile, *inner) if self.profile is not None else inner

    def allow_uris(self, uris: Iterable[str]) -> None:
        """Delegate run-scoped allow-list additions to the wrapped broker."""
        self.inner.allow_uris(uris)

    def with_profile(
        self,
        profile: ProfilePolicy | None,
        *,
        secrets_manager: SecretsManager | None = None,
    ) -> Broker:
        """Bind a profile or secrets manager without dropping an existing outer policy."""
        if profile is None and secrets_manager is None:
            return self
        if self.profile is None and (
            secrets_manager is None or self._secrets_manager is None or self._secrets_manager is secrets_manager
        ):
            return _ProfileBoundBroker(
                self.inner,
                profile,
                secrets_manager=secrets_manager if secrets_manager is not None else self._secrets_manager,
            )
        return _ProfileBoundBroker(self, profile, secrets_manager=secrets_manager)

    def _deny(self, uri: str, mode: str, reason: str) -> Grant:
        """Build a profile_policy deny Grant."""
        return Grant(f"grant-{secrets.token_hex(6)}", uri, mode, "deny", reason, None, "profile_policy")

    def decide(self, ctx: RunContext | RunScope, uri: str, mode: str, purpose: str) -> Grant:
        """Enforce MCP URI invariants and ProfilePolicy scheme/model pre-read rules before delegating to inner."""
        try:
            u = parse(uri)
        except UriError as exc:
            return self._deny(uri, mode, f"invalid URI: {exc}")
        if u.scheme == "mcp":
            mcp_err = check_mcp_uri(u, ctx, self.profile)
            if mcp_err is not None:
                return self._deny(uri, mode, mcp_err)
            if mode not in {"api", "retrieval"}:
                return self._deny(uri, mode, f"mcp:// URIs require mode 'api' or 'retrieval', not {mode}")
            if mode == "api" and self.profile is not None and self.profile.db_read_only:
                return self._deny(uri, mode, "profile enforces db_read_only; mutating MCP mode 'api' is denied")
        elif self.profile is not None:
            try:
                self.profile.check_uri_scheme(u.scheme)
                if u.scheme == "model":
                    _check_model_uri_preread(self.profile, uri)
            except ProveviError as exc:
                return self._deny(uri, mode, str(exc))
        return self.inner.decide(ctx, uri, mode, purpose)

    def authorize_tool(self, ctx: RunContext | RunScope, tool_name: str) -> Grant:
        """Authorize a named tool against ProfilePolicy and inner broker."""
        uri = f"tool://{tool_name}"
        if self.profile is not None:
            try:
                self.profile.check_tool(tool_name)
            except ProveviError as exc:
                return self._deny(uri, "api", str(exc))
        return self.inner.authorize_tool(ctx, tool_name)

    def authorize_model(
        self,
        ctx: RunContext | RunScope,
        model_ref: str,
        *,
        backend: str | None = None,
        credential_ref: str | None = None,
        resolved_model_id: str | None = None,
        pinned_model_uri: str | None = None,
        extra_model_ids: Sequence[str] = (),
    ) -> tuple[Grant, SecretLease | None]:
        """Authorize model access and optional credential_ref lease through ProfilePolicy and SecretsManager."""
        uri = model_ref if "://" in model_ref else f"model-id://{model_ref}"
        if self.profile is not None:
            try:
                if model_ref.startswith("model://"):
                    self.profile.check_uri_scheme("model")
                    _check_model_uri_preread(self.profile, model_ref)
                if backend is not None:
                    self.profile.check_backend(backend)
                self.profile.check_model(
                    model_ref,
                    resolved_model_id=resolved_model_id,
                    pinned_model_uri=pinned_model_uri,
                    extra_model_ids=extra_model_ids,
                )
            except ProveviError as exc:
                return self._deny(uri, "pinned_read", str(exc)), None
        if credential_ref is None or (self._secrets_manager is None and self.inner.secrets_manager is not None):
            return self.inner.authorize_model(
                ctx,
                model_ref,
                backend=backend,
                credential_ref=credential_ref,
                resolved_model_id=resolved_model_id,
                pinned_model_uri=pinned_model_uri,
                extra_model_ids=extra_model_ids,
            )
        inner_grant, _ = self.inner.authorize_model(
            ctx,
            model_ref,
            backend=backend,
            credential_ref=None,
            resolved_model_id=resolved_model_id,
            pinned_model_uri=pinned_model_uri,
            extra_model_ids=extra_model_ids,
        )
        if not inner_grant.granted:
            return inner_grant, None
        sm = self.secrets_manager
        if sm is None:
            return self._deny(uri, "pinned_read", "no SecretsManager configured for credential_ref"), None
        try:
            lease = sm.resolve(credential_ref)
        except SecretError as exc:
            return self._deny(uri, "pinned_read", f"credential resolution failed: {exc}"), None
        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        return (
            Grant(
                f"grant-{secrets.token_hex(6)}",
                uri,
                "pinned_read",
                "grant",
                "model and credential lease authorized",
                expires,
                "profile_policy",
                lease_id=lease.lease_id,
                lease_ref=lease.ref,
            ),
            lease,
        )

    def authorize_mcp(
        self,
        ctx: RunContext | RunScope,
        mcp_uri: str,
        *,
        mode: str = "api",
        tool_name: str | None = None,
        purpose: str = "mcp",
    ) -> Grant:
        """Enforce outer ProfilePolicy MCP and tool rules before delegating to inner.authorize_mcp()."""
        try:
            u = parse(mcp_uri)
        except UriError as exc:
            return self._deny(mcp_uri, mode, f"invalid URI: {exc}")
        if u.scheme != "mcp":
            return self._deny(mcp_uri, mode, f"expected mcp:// URI, got scheme {u.scheme!r}")
        if mode not in {"api", "retrieval"}:
            return self._deny(mcp_uri, mode, f"mcp:// URIs require mode 'api' or 'retrieval', not {mode}")
        mcp_err = check_mcp_uri(u, ctx, self.profile)
        if mcp_err is not None:
            return self._deny(mcp_uri, mode, mcp_err)
        if mode == "api" and self.profile is not None and self.profile.db_read_only:
            return self._deny(mcp_uri, mode, "profile enforces db_read_only; mutating MCP mode 'api' is denied")
        if tool_name is not None and self.profile is not None:
            try:
                self.profile.check_tool(tool_name)
            except ProveviError as exc:
                return self._deny(f"tool://{tool_name}", "api", str(exc))
        return self.inner.authorize_mcp(ctx, mcp_uri, mode=mode, tool_name=tool_name, purpose=purpose)

    def _inner_overrides_authorize_container_image(self) -> bool:
        """Return True when the wrapped inner broker overrides ``Broker.authorize_container_image``."""
        cur: Any = self.inner
        while isinstance(cur, _ProfileBoundBroker):
            cur = cur.inner
        return type(cur).authorize_container_image is not Broker.authorize_container_image

    def authorize_container_image(
        self,
        ctx: RunContext | RunScope,
        image_ref: str,
        *,
        catalog: Any = None,
        env: str | None = None,
        code_uri: str | None = None,
        mode: str = "lenient",
        secrets_manager: SecretsManager | None = None,
        auto_register: bool = False,
    ) -> tuple[Grant, Any, SecretLease | None]:
        """Enforce outer ProfilePolicy image rules, delegating when inner overrides container image auth."""
        mode = mode.strip().lower() if isinstance(mode, str) else ""
        eff_sm = secrets_manager if secrets_manager is not None else self.secrets_manager
        if not self._inner_overrides_authorize_container_image():
            return super().authorize_container_image(
                ctx,
                image_ref,
                catalog=catalog,
                env=env,
                code_uri=code_uri,
                mode=mode,
                secrets_manager=eff_sm,
                auto_register=auto_register,
            )
        from provcat import (
            ImageNotFoundError,
            ProvcatError,
            canonicalize_external_image_uri,
            read_image,
            validate_image_uri,
        )

        from .code_pkg import _validate_oci_image_ref
        from .image_resolver import (
            _check_raw_oci_http_policy,
            _check_registry_and_mirrors_http_policy,
            _effective_registry_host,
            _strip_tag_and_digest,
            map_ref_to_mirror,
            resolve_registry_host,
        )

        ctx_org = getattr(ctx, "org", None)
        tenant_org = ctx_org
        eff_env = env or getattr(ctx, "env", None) or "dev"
        img_http_env = eff_env
        eff_profiles = self.effective_profiles()

        def _cfg_mirrors(ref_for_mirror: str, reg_host: str, org_name: str | None) -> tuple[str, ...]:
            """Map configured ``registries:`` mirrors for ``reg_host`` onto ``ref_for_mirror``."""
            if catalog is None:
                return ()
            reg_cfg = catalog.registry_config(reg_host, tenant=org_name) or {}
            return tuple(
                dict.fromkeys(
                    map_ref_to_mirror(ref_for_mirror, str(m).strip())
                    for m in (reg_cfg.get("mirrors") or ())
                    if isinstance(m, str) and m.strip()
                )
            )

        clean_ref = image_ref.strip() if isinstance(image_ref, str) else ""
        pre_canon_uri: str | None = None
        try:
            if mode not in ("lenient", "strict"):
                raise ProvrunError(f"invalid evidence mode {mode!r}; expected 'lenient' or 'strict'")
            if clean_ref.startswith("image://"):
                parsed_u = validate_image_uri(clean_ref)
                tenant_org = ctx_org or parsed_u.org
                img_http_env = eff_env if (eff_env != "dev" or parsed_u.env == "dev") else parsed_u.env
                if self.profile is not None:
                    self.profile.check_uri_scheme("image")
                    self.profile.check_image(parsed_u.uri, origin=parsed_u.origin, mode=mode)
                if auto_register and parsed_u.origin == "ext" and parsed_u.registry and parsed_u.repo:
                    if catalog is None:
                        if not ctx_org or parsed_u.org != ctx_org:
                            raise ProvrunError(
                                f"cannot auto-register cross-tenant external image {clean_ref!r} "
                                f"for org {parsed_u.org!r} from run org {ctx_org!r}"
                            )
                        ctx_domain = getattr(ctx, "domain", None)
                        if not isinstance(ctx_domain, str) or not ctx_domain.strip():
                            raise ProvrunError(
                                f"cannot auto-register external image {clean_ref!r} without a run domain"
                            )
                        raw_ext_ref = _ext_uri_to_canonical_raw_ref(parsed_u, clean_ref, mode=mode)
                        _preflight_auto_register(
                            None,
                            raw_ext_ref,
                            canon_uri=parsed_u.uri,
                            reg_host=parsed_u.registry,
                            tenant_org=tenant_org,
                            env=img_http_env,
                            mode=mode,
                            profiles=eff_profiles,
                        )
                    else:
                        try:
                            existing_m = read_image(catalog, clean_ref, mode=mode)
                        except ImageNotFoundError:
                            if not ctx_org or parsed_u.org != ctx_org:
                                raise ProvrunError(
                                    f"cannot auto-register cross-tenant external image {clean_ref!r} "
                                    f"for org {parsed_u.org!r} from run org {ctx_org!r}"
                                )
                            ctx_domain = getattr(ctx, "domain", None)
                            if not isinstance(ctx_domain, str) or not ctx_domain.strip():
                                raise ProvrunError(
                                    f"cannot auto-register external image {clean_ref!r} without a run domain"
                                )
                            raw_ext_ref = _ext_uri_to_canonical_raw_ref(parsed_u, clean_ref, mode=mode)
                            _preflight_auto_register(
                                catalog,
                                raw_ext_ref,
                                canon_uri=parsed_u.uri,
                                reg_host=parsed_u.registry,
                                tenant_org=tenant_org,
                                env=img_http_env,
                                mode=mode,
                                profiles=eff_profiles,
                            )
                        else:
                            ex_mirrors: tuple[str, ...] = ()
                            ex_reg_ref: str | None = None
                            if existing_m.source.kind == "registry":
                                ex_host = _effective_registry_host(existing_m.source)
                                ex_mirrors = tuple(
                                    dict.fromkeys(
                                        [
                                            *(
                                                map_ref_to_mirror(existing_m.source.ref, m, digest=existing_m.digest)
                                                for m in existing_m.source.mirrors
                                            ),
                                            *_cfg_mirrors(existing_m.source.ref, ex_host, tenant_org),
                                        ]
                                    )
                                )
                                _check_registry_and_mirrors_http_policy(
                                    catalog, ex_host, ex_mirrors, tenant=tenant_org, env=img_http_env, mode=mode
                                )
                                ex_base = _strip_tag_and_digest(existing_m.source.ref)
                                ex_reg_ref = (
                                    f"{ex_base}@{existing_m.digest}" if existing_m.digest else existing_m.source.ref
                                )
                            for prof in eff_profiles:
                                prof.check_image(
                                    existing_m.pinned_uri or parsed_u.uri,
                                    origin=existing_m.origin,
                                    source_kind=existing_m.source.kind,
                                    resolved_ref=ex_reg_ref,
                                    mirrors=ex_mirrors,
                                    mode=mode,
                                )
            else:
                clean_ref = _validate_oci_image_ref(clean_ref, field_name="container_image")
                reg_host = resolve_registry_host(clean_ref)
                _check_raw_oci_http_policy(catalog, clean_ref, tenant=tenant_org, env=eff_env, mode=mode)
                if auto_register:
                    if not ctx_org:
                        raise ProvrunError(f"cannot auto-register raw external image {clean_ref!r} without a run org")
                    ctx_domain = getattr(ctx, "domain", None)
                    if not isinstance(ctx_domain, str) or not ctx_domain.strip():
                        raise ProvrunError(
                            f"cannot auto-register raw external image {clean_ref!r} without a run domain"
                        )
                    pre_canon_uri = (
                        canonicalize_external_image_uri(
                            clean_ref,
                            org=tenant_org,
                            domain=ctx_domain,
                            env=eff_env,
                            mode=mode,
                        )
                        if catalog is not None
                        else None
                    )
                    _preflight_auto_register(
                        catalog,
                        clean_ref,
                        canon_uri=pre_canon_uri,
                        reg_host=reg_host,
                        tenant_org=tenant_org,
                        env=eff_env,
                        mode=mode,
                        profiles=eff_profiles,
                    )
                elif self.profile is not None:
                    raw_mirrors = _cfg_mirrors(clean_ref, reg_host, tenant_org)
                    self.profile.check_image(
                        None,
                        raw_ref=clean_ref,
                        source_kind="registry",
                        resolved_ref=clean_ref,
                        mirrors=raw_mirrors,
                        mode=mode,
                        auto_register=False,
                    )
        except (ProvcatError, ProvrunError, ProveviError) as exc:
            return self._deny(clean_ref or str(image_ref), "pinned_read", str(exc)), None, None
        grant, manifest, lease = self.inner.authorize_container_image(
            ctx,
            image_ref,
            catalog=catalog,
            env=env,
            code_uri=code_uri,
            mode=mode,
            secrets_manager=eff_sm,
            auto_register=auto_register,
        )
        if not grant.granted:
            return grant, manifest, lease

        try:
            if manifest is not None:
                m_uri_for_meta = manifest.pinned_uri or manifest.uri
                m_tenant = tenant_org
                m_http_env = img_http_env
                if m_uri_for_meta and m_uri_for_meta.startswith("image://"):
                    m_parsed = validate_image_uri(m_uri_for_meta)
                    m_tenant = m_tenant or m_parsed.org
                    if m_http_env == "dev" and m_parsed.env != "dev":
                        m_http_env = m_parsed.env
                reg_ref: str | None = None
                all_mirrors: list[str] = []
                if manifest.source.kind == "registry":
                    reg_host = _effective_registry_host(manifest.source)
                    base_no_tag = _strip_tag_and_digest(manifest.source.ref)
                    reg_ref = f"{base_no_tag}@{manifest.digest}" if manifest.digest else manifest.source.ref
                    for m in manifest.source.mirrors:
                        all_mirrors.append(map_ref_to_mirror(manifest.source.ref, m, digest=manifest.digest))
                    if catalog is not None:
                        reg_cfg = catalog.registry_config(reg_host, tenant=m_tenant) or {}
                        for m in reg_cfg.get("mirrors") or ():
                            if isinstance(m, str) and m.strip():
                                all_mirrors.append(
                                    map_ref_to_mirror(manifest.source.ref, m.strip(), digest=manifest.digest)
                                )
                    _check_registry_and_mirrors_http_policy(
                        catalog,
                        reg_host,
                        tuple(dict.fromkeys(all_mirrors)),
                        tenant=m_tenant,
                        env=m_http_env,
                        mode=mode,
                    )
                if self.profile is not None:
                    self.profile.check_image(
                        manifest.pinned_uri or manifest.uri or None,
                        origin=manifest.origin,
                        source_kind=manifest.source.kind,
                        resolved_ref=reg_ref,
                        mirrors=tuple(dict.fromkeys(all_mirrors)),
                        mode=mode,
                    )
            elif clean_ref.startswith("image://"):
                if lease is not None and eff_sm is not None:
                    eff_sm.revoke(lease)
                return (
                    self._deny(image_ref, "pinned_read", "inner broker returned no manifest for image:// URI"),
                    None,
                    None,
                )
            else:
                clean_raw = _validate_oci_image_ref(clean_ref, field_name="container_image")
                _check_raw_oci_http_policy(catalog, clean_raw, tenant=tenant_org, env=eff_env, mode=mode)
                if self.profile is not None:
                    raw_mirrors = _cfg_mirrors(clean_raw, resolve_registry_host(clean_raw), tenant_org)
                    self.profile.check_image(
                        pre_canon_uri,
                        raw_ref=clean_raw,
                        origin="ext" if auto_register else None,
                        source_kind="registry",
                        resolved_ref=clean_raw,
                        mirrors=raw_mirrors,
                        mode=mode,
                        auto_register=auto_register,
                    )
        except (ProveviError, ProvrunError, ProvcatError) as exc:
            if lease is not None and eff_sm is not None:
                eff_sm.revoke(lease)
            return self._deny(image_ref, "pinned_read", str(exc)), None, None
        return grant, manifest, lease
