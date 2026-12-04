"""Permission broker interface and initial AllowAllBroker implementation."""

from __future__ import annotations

import json
import logging
import secrets
from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass, field

from provcat import Catalog
from provrun.access import Broker, Grant, StubBroker
from provrun.spec import RunSettings

from .identity import Principal

__all__ = [
    "CATALOG_ACTIONS",
    "ActionRequest",
    "AllowAllBroker",
    "PermissionBroker",
    "PermissionSummary",
]

#: Standard catalog actions evaluated for the Catalog Permissions panel.
CATALOG_ACTIONS: tuple[str, ...] = ("catalog.read", "catalog.resolve", "catalog.write", "catalog.delete")
_WRITE_ACTIONS = frozenset({"catalog.write", "catalog.delete"})
_AUDIT_LOGGER = logging.getLogger("provui.audit")


@dataclass(frozen=True)
class ActionRequest:
    """Permission question evaluated by a PermissionBroker for one API call."""

    principal: Principal  # Signed-in principal making the request
    action: str  # Action name, such as "catalog.read" or "run.create"
    resource: str  # Logical URI, run ID, role name or "*"
    mode: str | None = None  # Optional provrun access mode when applicable
    scope: dict[str, str] = field(default_factory=dict)  # Optional org, domain, project, env scope


@dataclass(frozen=True)
class PermissionSummary:
    """Effective decision for one role and action on a catalog element."""

    role: str  # Stakeholder role name
    action: str  # Action name evaluated
    decision: str  # "grant" or "deny"
    reason: str  # Human-readable explanation for the decision
    policy: str  # Policy name that produced the decision

    def as_dict(self) -> dict[str, str]:  # JSON-serializable view of this summary
        """Return a JSON-serializable dictionary describing this permission summary."""
        return {
            "role": self.role,
            "action": self.action,
            "decision": self.decision,
            "reason": self.reason,
            "policy": self.policy,
        }


class PermissionBroker(ABC):
    """Abstract authorization broker bridging UI actions and provrun runs."""

    name: str  # Short broker identifier, such as "allow_all"

    @abstractmethod
    def decide_action(
        self,
        req: ActionRequest,  # Action request describing principal, action and resource
    ) -> Grant:  # provrun.access.Grant with decision "grant" or "deny"
        """Return a provrun Grant deciding whether principal may run action on resource."""

    @abstractmethod
    def effective_permissions(
        self,
        resource: str,  # Catalog element URI or configuration path
        roles: Iterable[str],  # Roles to evaluate
        *,
        read_only: bool = False,  # True when the backing store driver forbids writes
    ) -> list[PermissionSummary]:  # Effective decision per role and catalog action
        """Evaluate effective actions per role for the Catalog Permissions panel."""

    def for_run(
        self,
        principal: Principal,  # Signed-in principal starting the run
        run_settings: RunSettings,  # Run settings with org, domain, env and actor
        catalog: Catalog,  # Catalog whose stores define the physical schemes
        *,
        allow: Iterable[str] = (),  # Declared input and experiment URIs allowed for this run
    ) -> Broker:  # provrun.access.Broker bound for run execution
        """Return a provrun Broker bound to this principal for run execution."""
        return StubBroker(allow=allow, physical_schemes=catalog.stores.keys())


class AllowAllBroker(PermissionBroker):
    """Initial broker that grants every authenticated UI action and logs an audit line."""

    name: str = "allow_all"

    def __init__(
        self,
        *,
        audit_logger: logging.Logger | None = None,  # Optional logger for structured audit lines
    ):
        self._logger = audit_logger or _AUDIT_LOGGER

    def decide_action(
        self,
        req: ActionRequest,  # Action request to grant and record
    ) -> Grant:  # Grant with policy "allow_all"
        """Grant the action and emit a structured audit log record."""
        grant = Grant(
            id=f"grant-{secrets.token_hex(6)}",
            uri=req.resource,
            mode=req.mode or req.action,
            decision="grant",
            reason="initial allow-all broker",
            expires_at=None,
            policy="allow_all",
        )
        self._logger.info(
            json.dumps(
                {
                    "event": "permission_decision",
                    "principal": req.principal.id,
                    "actor": req.principal.actor,
                    "action": req.action,
                    "resource": req.resource,
                    "decision": grant.decision,
                    "grant_id": grant.id,
                    "policy": grant.policy,
                    "scope": req.scope,
                },
                sort_keys=True,
            )
        )
        return grant

    def effective_permissions(
        self,
        resource: str,  # Catalog element URI or configuration path
        roles: Iterable[str],  # Stakeholder roles to summarize
        *,
        read_only: bool = False,  # True when the store driver forbids writes and deletes
    ) -> list[PermissionSummary]:  # Summaries for each role and catalog action
        """Report every action as granted, except writes on read-only stores."""
        out: list[PermissionSummary] = []
        for role in roles:
            for action in CATALOG_ACTIONS:
                if read_only and action in _WRITE_ACTIONS:
                    out.append(
                        PermissionSummary(
                            role=role,
                            action=action,
                            decision="deny",
                            reason="store driver is read-only",
                            policy="store_driver",
                        )
                    )
                else:
                    out.append(
                        PermissionSummary(
                            role=role,
                            action=action,
                            decision="grant",
                            reason="initial allow-all broker",
                            policy="allow_all",
                        )
                    )
        return out
