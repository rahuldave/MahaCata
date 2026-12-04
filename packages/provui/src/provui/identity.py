"""Identity types and stakeholder role definitions for provui."""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["ROLES", "Principal"]

#: Supported stakeholder roles for views and future access rules.
ROLES: tuple[str, ...] = ("researcher", "user", "systems", "compliance", "executive")


@dataclass(frozen=True)
class Principal:
    """Signed-in identity of an HTTP request.

    Holds the stable user ID, the actor email recorded in provrun evidence,
    the default org and the stakeholder roles assigned to the user.
    """

    id: str  # Stable user ID (username in file, or subject claim in OIDC)
    actor: str  # Email or actor string recorded in provrun evidence
    display_name: str  # Human-readable name shown in the top bar
    org: str  # Default tenant or organization
    roles: tuple[str, ...]  # One or more stakeholder roles from ROLES
    groups: tuple[str, ...] = ()  # Optional directory or IdP group IDs
    auth_source: str = "password_file"  # Name of the auth provider that issued this principal

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("principal id must not be empty")
        if not self.actor.strip():
            raise ValueError("principal actor must not be empty")
        if not self.org.strip():
            raise ValueError("principal org must not be empty")
        if not self.roles:
            raise ValueError("principal must have at least one role")
        unknown = [role for role in self.roles if role not in ROLES]
        if unknown:
            raise ValueError(f"unknown role(s): {', '.join(unknown)}")
        unique = tuple(dict.fromkeys(self.roles))
        object.__setattr__(self, "roles", unique)

    @property
    def primary_role(self) -> str:
        """Return the first role assigned to this principal."""
        return self.roles[0]

    def as_dict(self) -> dict[str, object]:  # JSON-serializable view of this principal
        """Return a JSON-serializable dictionary describing this principal."""
        return {
            "id": self.id,
            "actor": self.actor,
            "display_name": self.display_name,
            "org": self.org,
            "roles": list(self.roles),
            "primary_role": self.primary_role,
            "groups": list(self.groups),
            "auth_source": self.auth_source,
        }
