"""Allowlisted catalog of runnable MahaCata tutorials and tours."""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["TOURS", "TourEntry", "get_tour", "list_tours"]


@dataclass(frozen=True)
class TourEntry:
    """Metadata for one repository tutorial or tour script."""

    id: str  # Stable tour identifier used in API paths
    title: str  # Short human-readable title
    kind: str  # "tutorial" or "tour"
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
        package="all",
        script="tours/tutorial/run.sh",
        supports_online=True,
        summary="Walks through provcat, provrun and provevi end to end.",
    ),
    TourEntry(
        id="provcat-tutorial",
        title="provcat Tutorial",
        kind="tutorial",
        package="provcat",
        script="tours/provcat-tutorial/run.sh",
        supports_online=False,
        summary="Resolves, pins, caches and writes catalog URIs step by step.",
    ),
    TourEntry(
        id="provrun-tutorial",
        title="provrun Tutorial",
        kind="tutorial",
        package="provrun",
        script="tours/provrun-tutorial/run.sh",
        supports_online=True,
        summary="Runs an agent on catalog data and inspects the recorded evidence.",
    ),
    TourEntry(
        id="provevi-tutorial",
        title="provevi Tutorial",
        kind="tutorial",
        package="provevi",
        script="tours/provevi-tutorial/run.sh",
        supports_online=False,
        summary="Queries SQLite evidence tables, checks hash chains and detects tampering.",
    ),
    TourEntry(
        id="provcat",
        title="provcat Tour",
        kind="tour",
        package="provcat",
        script="tours/provcat/run.sh",
        supports_online=True,
        summary="Demonstrates buckets, snapshots, fsspec and remote read-only stores.",
    ),
    TourEntry(
        id="provrun",
        title="provrun Tour",
        kind="tour",
        package="provrun",
        script="tours/provrun/run.sh",
        supports_online=True,
        summary="Demonstrates OTLP routing, MLflow copy, live feeds, experiments and streaming.",
    ),
    TourEntry(
        id="provevi",
        title="provevi Tour",
        kind="tour",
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
