"""Shared validation constants and helpers reused across provcat, provevi, and provrun.

Keeping credential reference schemes, forbidden hop-by-hop headers, and Docker Hub
hostname normalization in ``provcat`` gives every package one source of truth without
duplicating regexes or allowlists.
"""

from __future__ import annotations

import re

__all__ = [
    "CREDENTIAL_REF_RE",
    "DOCKER_HUB_ALIASES",
    "FORBIDDEN_AUTH_HEADERS",
    "VALID_CREDENTIAL_SCHEMES",
    "is_valid_credential_ref",
    "normalize_registry_host",
]

VALID_CREDENTIAL_SCHEMES: frozenset[str] = frozenset({"env", "local-vault", "azure-kv", "vault", "role", "auth-file"})

_CREDENTIAL_SCHEME_ALT = "|".join(re.escape(s) for s in sorted(VALID_CREDENTIAL_SCHEMES, key=len, reverse=True))
CREDENTIAL_REF_RE: re.Pattern[str] = re.compile(rf"^(?:{_CREDENTIAL_SCHEME_ALT}):[^\s\x00-\x1f\x7f]+\Z")

FORBIDDEN_AUTH_HEADERS: frozenset[str] = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "upgrade",
        "content-type",
        "accept",
    }
)

DOCKER_HUB_ALIASES: frozenset[str] = frozenset({"index.docker.io", "registry-1.docker.io"})


def is_valid_credential_ref(
    ref: str,  # Candidate host SecretsManager reference string such as "env:OPENAI_API_KEY"
) -> bool:  # True when ref uses a supported non-secret scheme with a non-empty target
    """Return True when ``ref`` matches a valid non-secret host credential reference."""
    return isinstance(ref, str) and bool(CREDENTIAL_REF_RE.fullmatch(ref.strip()))


def normalize_registry_host(
    host: str,  # Raw registry hostname such as "index.docker.io" or "GHCR.IO"
) -> str:  # Lowercase canonical registry host with Docker Hub aliases mapped to "docker.io"
    """Normalize a container registry hostname and map legacy Docker Hub aliases to ``docker.io``."""
    clean = host.strip().lower()
    if clean in DOCKER_HUB_ALIASES:
        return "docker.io"
    return clean
