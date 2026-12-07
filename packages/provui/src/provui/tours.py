"""Allowlisted catalog of runnable MahaCata tutorials and tours."""

from __future__ import annotations

import re
from dataclasses import dataclass

from provevi.apps import AppManifest
from provevi.projects import ProjectManifest

__all__ = [
    "TOURS",
    "TourEntry",
    "get_tour",
    "list_tours",
    "tour_app_uri",
    "tour_project_uri",
    "tour_to_app_manifest",
    "tour_to_project_manifest",
]

_APP_SEGMENT_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")


@dataclass(frozen=True)
class TourEntry:
    """Metadata for one repository tutorial or tour script."""

    id: str  # Stable tour identifier used in API paths
    title: str  # Short human-readable title
    kind: str  # "tutorial" or "tour"
    app_kind: str  # Catalog app:// manifest kind ("agent" or "workflow")
    package: str  # Primary package covered ("all", "provcat", "provrun", "provevi")
    script: str  # Relative path to the shell script inside the repository
    supports_online: bool  # True when the script accepts --online for live services
    summary: str  # One-sentence description of what the script demonstrates

    def as_dict(self) -> dict[str, object]:  # JSON-serializable view of this tour entry
        """Return a JSON-serializable dictionary describing this tour."""
        return {
            "id": self.id,
            "title": self.title,
            "kind": self.kind,
            "app_kind": self.app_kind,
            "default_project_uri": tour_project_uri(self),
            "default_app_uri": tour_app_uri(self),
            "package": self.package,
            "script": self.script,
            "supports_online": self.supports_online,
            "summary": self.summary,
        }


#: Allowlisted tutorials and tours shipped with MahaCata.
TOURS: tuple[TourEntry, ...] = (
    TourEntry(
        id="tutorial",
        title="Overall MahaCata Tutorial",
        kind="tutorial",
        app_kind="agent",
        package="all",
        script="tours/tutorial/run.sh",
        supports_online=True,
        summary="Walks through provcat, provrun and provevi end to end.",
    ),
    TourEntry(
        id="provcat-tutorial",
        title="provcat Tutorial",
        kind="tutorial",
        app_kind="workflow",
        package="provcat",
        script="tours/provcat-tutorial/run.sh",
        supports_online=False,
        summary="Resolves, pins, caches and writes catalog URIs step by step.",
    ),
    TourEntry(
        id="provrun-tutorial",
        title="provrun Tutorial",
        kind="tutorial",
        app_kind="agent",
        package="provrun",
        script="tours/provrun-tutorial/run.sh",
        supports_online=True,
        summary="Runs an agent on catalog data and inspects the recorded evidence.",
    ),
    TourEntry(
        id="provevi-tutorial",
        title="provevi Tutorial",
        kind="tutorial",
        app_kind="agent",
        package="provevi",
        script="tours/provevi-tutorial/run.sh",
        supports_online=False,
        summary="Queries SQLite evidence tables, checks hash chains and detects tampering.",
    ),
    TourEntry(
        id="provcat",
        title="provcat Tour",
        kind="tour",
        app_kind="workflow",
        package="provcat",
        script="tours/provcat/run.sh",
        supports_online=True,
        summary="Demonstrates buckets, snapshots, fsspec and remote read-only stores.",
    ),
    TourEntry(
        id="provrun",
        title="provrun Tour",
        kind="tour",
        app_kind="agent",
        package="provrun",
        script="tours/provrun/run.sh",
        supports_online=True,
        summary="Demonstrates OTLP routing, MLflow copy, live feeds, experiments and streaming.",
    ),
    TourEntry(
        id="provevi",
        title="provevi Tour",
        kind="tour",
        app_kind="agent",
        package="provevi",
        script="tours/provevi/run.sh",
        supports_online=False,
        summary="Demonstrates verification, filtered replay, experiment queries and tamper checks.",
    ),
)

_BY_ID: dict[str, TourEntry] = {entry.id: entry for entry in TOURS}


def list_tours() -> list[TourEntry]:  # All allowlisted tutorials and tours in display order
    """Return every allowlisted MahaCata tutorial and tour."""
    return list(TOURS)


def get_tour(
    tour_id: str,  # Stable tour identifier to look up
) -> TourEntry | None:  # Matching TourEntry, or None when not found
    """Look up an allowlisted tutorial or tour by its identifier."""
    return _BY_ID.get(tour_id)


def tour_app_uri(
    entry: TourEntry,  # Allowlisted tutorial or tour entry
    *,
    org: str = "mahacata",  # Catalog org segment
    team: str = "tours",  # Catalog team segment
    env: str = "dev",  # Catalog environment segment
) -> str:  # Logical app:// URI for this tutorial or tour
    """Build the logical ``app://`` URI for a MahaCata tutorial or tour."""
    for label, value in (("org", org), ("team", team), ("env", env)):
        if not isinstance(value, str) or not _APP_SEGMENT_RE.fullmatch(value):
            raise ValueError(f"invalid {label} segment {value!r}; expected lowercase letters, digits, '-' or '_'")
    return f"app://{org}/{team}/{env}/{entry.id}"


def tour_project_uri(
    entry: TourEntry,  # Allowlisted tutorial or tour entry
    *,
    org: str = "mahacata",  # Catalog org segment
    team: str = "tours",  # Catalog team segment
    env: str = "dev",  # Catalog environment segment
) -> str:  # Logical project:// URI for this tutorial or tour
    """Build the logical ``project://`` URI for a MahaCata tutorial or tour."""
    for label, value in (("org", org), ("team", team), ("env", env)):
        if not isinstance(value, str) or not _APP_SEGMENT_RE.fullmatch(value):
            raise ValueError(f"invalid {label} segment {value!r}; expected lowercase letters, digits, '-' or '_'")
    return f"project://{org}/{team}/{env}/{entry.id}"


def tour_to_project_manifest(
    entry: TourEntry,  # Allowlisted tutorial or tour entry
    *,
    owner: str = "mahacata",  # Owning team or actor email written to the project record
) -> ProjectManifest:  # Validated ProjectManifest describing this tutorial or tour
    """Build the ``ProjectManifest`` for a MahaCata tutorial or tour."""
    return ProjectManifest(
        kind=entry.app_kind,
        description=f"{entry.title}: {entry.summary}",
        owner=owner,
        entrypoint=entry.script,
        supports_online=entry.supports_online,
    )


def tour_to_app_manifest(
    entry: TourEntry,  # Allowlisted tutorial or tour entry
    *,
    owner: str = "mahacata",  # Owning team or actor email written to app.yaml
) -> AppManifest:  # Validated AppManifest describing this tutorial or tour
    """Build the ``app.yaml`` manifest for a MahaCata tutorial or tour."""
    return AppManifest(
        kind=entry.app_kind,
        description=f"{entry.title}: {entry.summary}",
        owner=owner,
        entrypoint=entry.script,
        supports_online=entry.supports_online,
    )
