"""Cataloged applications stored at ``app://`` folders with ``app.yaml`` manifests.

An application sits above experiments, agents and runs at a logical URI such as
``app://acme/risk/dev/revenue-assistant``. Its folder holds ``app.yaml``::

    kind: agent
    description: Revenue Q&A assistant over quarterly filings.
    owner: risk-ml@example.com
    experiments:
      - experiment://acme/risk/dev/credit/q
    agents:
      - acme/risk/dev/revenue-agent
    entrypoint: runs/revenue.yaml
    supports_online: true

``write_app`` writes and commits ``app.yaml`` on commit-capable stores, and
``read_app`` reads it at a pin.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = ["APP_FILE", "APP_KINDS", "AppManifest", "PinnedApp", "read_app", "write_app"]

#: Supported application kinds for ``app.yaml``.
APP_KINDS: tuple[str, ...] = ("agent", "eval", "workflow", "service")

#: File name stored inside each ``app://`` folder.
APP_FILE = "app.yaml"

_KEYS = ("kind", "description", "owner", "experiments", "agents", "entrypoint", "supports_online")
_NO_COMMIT_MARKERS = (
    "has no commits",
    "no provcat commit",
    "versioning is off",
    "versioning is suspended",
    "no blob versions",
    "no version ID",
)


@dataclass(frozen=True)
class AppManifest:
    """Metadata stored in ``app.yaml`` for one cataloged application."""

    kind: str  # One of APP_KINDS ("agent", "eval", "workflow", "service")
    description: str  # Short summary of what the application does
    owner: str = ""  # Optional owning team or email
    experiments: tuple[str, ...] = field(default=())  # Default experiment:// URIs linked to this app
    agents: tuple[str, ...] = field(default=())  # Default agent class names linked to this app
    entrypoint: str = ""  # Optional single-line script or run file path
    supports_online: bool = False  # True when the application accepts an online execution mode

    def __post_init__(self) -> None:
        if self.kind not in APP_KINDS:
            raise ProveviError(f"an app's kind must be one of {', '.join(APP_KINDS)}, not {self.kind!r}")
        if not isinstance(self.description, str) or not self.description.strip():
            raise ProveviError("an app needs a description")
        if not isinstance(self.owner, str):
            raise ProveviError("an app's owner must be text")
        if not isinstance(self.entrypoint, str) or any(ch in self.entrypoint for ch in ("\x00", "\r", "\n")):
            raise ProveviError("an app's entrypoint must be single-line text")
        if not isinstance(self.supports_online, bool):
            raise ProveviError("an app's supports_online must be true or false")
        for name, values in (("experiments", self.experiments), ("agents", self.agents)):
            if isinstance(values, str) or not all(isinstance(v, str) and v for v in values):
                raise ProveviError(f"an app's {name} must be a list of texts")
        object.__setattr__(self, "experiments", tuple(self.experiments))
        object.__setattr__(self, "agents", tuple(self.agents))

    def to_dict(self) -> dict[str, Any]:  # Dictionary matching app.yaml keys
        """Return the application manifest as a plain dictionary."""
        return {
            "kind": self.kind,
            "description": self.description,
            "owner": self.owner,
            "experiments": list(self.experiments),
            "agents": list(self.agents),
            "entrypoint": self.entrypoint,
            "supports_online": self.supports_online,
        }

    def to_bytes(self) -> bytes:  # UTF-8 YAML bytes
        """Serialize this manifest as YAML with keys in a fixed order."""
        return yaml.safe_dump(self.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")

    @classmethod
    def from_bytes(
        cls,
        raw: bytes,  # UTF-8 YAML bytes of an app.yaml file
        where: str = "the app",  # Label used in error messages
    ) -> AppManifest:  # Validated AppManifest
        """Parse and validate an ``app.yaml`` file."""
        try:
            data = yaml.safe_load(raw.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as exc:
            raise ProveviError(f"{where} is not YAML: {exc}") from exc
        if not isinstance(data, dict):
            raise ProveviError(f"{where} is not a mapping")
        unknown = sorted(set(data) - set(_KEYS), key=str)
        if unknown:
            raise ProveviError(f"{where} has unknown keys: {', '.join(map(str, unknown))}")
        for name in ("experiments", "agents"):
            if data.get(name) is not None and not isinstance(data[name], list):
                raise ProveviError(f"{where}: an app's {name} must be a list of texts")
        owner = data.get("owner")
        entrypoint = data.get("entrypoint")
        supports_online = data.get("supports_online")
        try:
            return cls(
                kind=data.get("kind"),  # type: ignore[arg-type]
                description=data.get("description"),  # type: ignore[arg-type]
                owner="" if owner is None else owner,
                experiments=tuple(data.get("experiments") or ()),
                agents=tuple(data.get("agents") or ()),
                entrypoint="" if entrypoint is None else entrypoint,
                supports_online=False if supports_online is None else supports_online,
            )
        except ProveviError as exc:
            raise ProveviError(f"{where}: {exc}") from None


@dataclass(frozen=True)
class PinnedApp:
    """One version of a cataloged application read from or written to provcat."""

    uri: str  # Base app:// URI without selector
    pin: str  # Pinned URI with ?at=commit:... when committed, or base URI otherwise
    sha256: str  # SHA-256 hex digest of app.yaml bytes
    app: AppManifest  # Parsed AppManifest
    pinned: bool = True  # True when pin names an immutable commit

    def as_dict(self) -> dict[str, Any]:  # Plain dictionary ready for JSON serialization
        """Return a JSON-serializable view of this application version."""
        return {
            "uri": self.uri,
            "pin": self.pin,
            "sha256": self.sha256,
            "pinned": self.pinned,
            "app": self.app.to_dict(),
        }


def _app_folder(uri: str) -> str:
    """Validate an app:// folder URI and strip any selector."""
    if not isinstance(uri, str) or not uri.startswith("app://"):
        raise ProveviError(f"{uri!r} is not an app URI, which starts with app://")
    base = uri.split("?", 1)[0].rstrip("/")
    if base.endswith("/" + APP_FILE):
        raise ProveviError(f"{uri}: name the app folder, not {APP_FILE}")
    return base


def write_app(
    catalog: Catalog,  # Catalog used to write and commit app.yaml
    uri: str,  # Base app:// folder URI without ?at=
    app: AppManifest,  # Application manifest to write
    message: str,  # Commit message recorded when the store supports commits
    *,
    require_commit: bool = True,  # Require a commit-capable store when True
) -> PinnedApp:  # Written PinnedApp with pin and SHA-256
    """Write ``app.yaml`` in an ``app://`` folder and commit it when supported."""
    base = _app_folder(uri)
    if "?" in uri:
        raise ProveviError(f"{uri}: write an app at its URI, with no ?at=")
    raw = app.to_bytes()
    catalog.put(f"{base}/{APP_FILE}", raw)
    if require_commit:
        catalog.commit(base, message)
        return read_app(catalog, base)
    from provcat.errors import StoreError

    try:
        catalog.commit(base, message)
    except StoreError as exc:
        msg = str(exc)
        if any(marker in msg for marker in _NO_COMMIT_MARKERS):
            return PinnedApp(base, base, sha256_bytes(raw), app, pinned=False)
        if "nothing to commit" in msg:
            return read_app(catalog, base, require_commit=False)
        raise
    return read_app(catalog, base, require_commit=False)


def read_app(
    catalog: Catalog,  # Catalog used to pin and read app.yaml
    uri: str,  # app:// folder URI, optionally pinned with ?at=
    *,
    require_commit: bool = True,  # Raise ProveviError when store has no commit pins
) -> PinnedApp:  # Parsed PinnedApp with pin and SHA-256
    """Read an ``app.yaml`` manifest from an ``app://`` folder."""
    base = _app_folder(uri)
    from provcat.errors import StoreError

    try:
        pinned_uri = catalog.pin(uri)
    except StoreError as exc:
        if (
            not require_commit
            and ("?at=" not in uri or "?at=branch:" in uri)
            and any(marker in str(exc) for marker in _NO_COMMIT_MARKERS)
        ):
            target = f"{base}/{APP_FILE}?{uri.split('?', 1)[1]}" if "?at=branch:" in uri else f"{base}/{APP_FILE}"
            raw = catalog.read(target)
            return PinnedApp(base, base, sha256_bytes(raw), AppManifest.from_bytes(raw, target), pinned=False)
        raise
    pinned = str(pinned_uri)
    if "?at=commit:" in pinned:
        selector = pinned.split("?at=", 1)[1]
        pin = f"{base}?at={selector}"
        raw = catalog.read(f"{base}/{APP_FILE}?at={selector}")
        return PinnedApp(base, pin, sha256_bytes(raw), AppManifest.from_bytes(raw, f"{pin}/{APP_FILE}"), pinned=True)
    store = catalog.stores.get(pinned_uri.scheme)
    if (
        store is not None
        and getattr(store, "refs_in_path", False)
        and callable(getattr(store, "commit", None))
        and pinned_uri.segments
    ):
        commit_id = pinned_uri.segments[0]
        pin = f"{base}?at=commit:{commit_id}"
        raw = catalog.read(f"{base}/{APP_FILE}?at=commit:{commit_id}")
        return PinnedApp(base, pin, sha256_bytes(raw), AppManifest.from_bytes(raw, f"{pin}/{APP_FILE}"), pinned=True)
    if require_commit:
        raise ProveviError(f"{uri}: its store has no commits, so the app cannot be pinned")
    raw = catalog.read(f"{base}/{APP_FILE}")
    return PinnedApp(base, base, sha256_bytes(raw), AppManifest.from_bytes(raw, f"{base}/{APP_FILE}"), pinned=False)
