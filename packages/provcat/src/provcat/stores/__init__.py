"""Stores read and write physical URIs. One driver class serves one kind of storage.

This follows the Perl URI module, where the URI scheme picks the class. A store is a
named instance of a driver with options, so two stores, such as ``s3://`` and a
configured ``s3-acme://``, can use the same driver with different endpoints.
Register a new driver with ``register_driver``.

A driver gives four things:

- ``stat(uri, cache)``: one Entry, a file or a folder, or NotFound.
- ``list(uri, cache)``: the Entries directly inside a folder.
- ``pin(uri, cache)``: the URI with any moving name (a branch) replaced by a fixed one.
- ``fetch(uri, cache)``: a local path that holds the object.

Every driver but ``github`` and ``hf`` can be written, and also gives:

- ``put(uri, src, cache)``: write the local file ``src`` at ``uri``, and return its Entry.
- ``delete(uri, cache)``: delete the object at ``uri``.

The ``lakefs`` driver and the object stores (``s3``, ``gcs`` and ``azure``) also
give ``commit`` and ``branch``. An object store needs versioning on its bucket
for a commit. ``lakefs`` also gives ``merge``. ``github`` and ``hf`` refuse writes
with a StoreError.

Every method takes the cache, because pinning a moving name records what it
pointed at, and offline mode reads only the cache.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..cache import Cache
from ..errors import ConfigError, StoreError
from ..uri import Uri

__all__ = ["DRIVERS", "CommitInfo", "Entry", "Store", "register_driver"]


@dataclass(frozen=True)
class CommitInfo:
    """One commit entry returned by ``Catalog.log()``."""

    id: str  # Commit identifier (hash or lakeFS commit ID)
    message: str  # Commit message
    time: str  # ISO 8601 UTC timestamp of the commit
    parent: str | None = None  # Parent commit identifier, or None for the initial commit
    metadata: dict[str, str] = field(default_factory=dict)  # Key-value metadata stored on the commit

    def as_dict(self) -> dict[str, object]:  # Plain dict ready for JSON serialization
        """Return this commit record as a JSON-serializable dictionary."""
        return {
            "id": self.id,
            "message": self.message,
            "time": self.time,
            "parent": self.parent,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class Entry:
    """One file or folder in a store, as stat, list and put describe it."""

    uri: Uri  # The physical URI of the file or folder
    kind: str  # "file" or "folder"
    size: int | None = None  # The size in bytes; None for a folder, or when the store does not say
    version: str | None = None  # A value that changes when the content changes

    def as_dict(self) -> dict:  # The four fields, with the URI as text, ready for JSON
        """The entry as a plain dict, as provc prints it."""
        return {"uri": str(self.uri), "kind": self.kind, "size": self.size, "version": self.version}


class Store(ABC):
    """The interface of a store driver that reads, and may write, the physical URIs of one kind of storage.

    A subclass sets ``driver``, the name that ``driver:`` in the configuration
    picks, and is registered with ``register_driver``."""

    driver: str = ""
    # True when fetch reads a branch at the version that pin gives. The
    # catalog then pins first, so the hooks at pin see each version read.
    fetch_pins: bool = False
    # True when a ref of any kind, a branch, a tag or a commit, can stand in
    # the path, as in lakeFS. A bucket sets it False: only a branch stands in
    # its path, and a fixed version goes in ?at=. The resolver reads it to fill
    # {ref} (see provcat.resolver).
    refs_in_path: bool = True
    # True when this store supports folder commit() and log() calls.
    supports_commits: bool = False
    # True when ts:BRANCH@TIME names a branch on the left of @ (GitHub, HF).
    ts_names_branch: bool = False
    # True when this store reads and writes files on the local filesystem.
    is_local_file: bool = False
    # Host environment variables a trusted worker needs to reach this driver.
    worker_env_keys: tuple[str, ...] = ()

    @classmethod
    def worker_env_keys_for_options(
        cls,
        options: Mapping[str, Any] | None = None,  # Optional store config mapping for dynamic env key options
    ) -> tuple[str, ...]:  # Host env var names needed by a worker for this driver and options
        """Return host env var names needed by a worker for this driver and its configured options."""
        del options
        return cls.worker_env_keys

    @staticmethod
    def _clean_env_keys(names: list[Any]) -> tuple[str, ...]:
        """Filter candidate env var names to valid POSIX identifiers while preserving order."""
        out: list[str] = []
        for item in names:
            if isinstance(item, str):
                clean = item.strip()
                if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", clean):
                    out.append(clean)
        return tuple(dict.fromkeys(out))

    def __init__(
        self,
        name: str,  # The store's name in the configuration, which is also the scheme of its URIs
        options: dict | None = None,  # Store options without driver, checked against option_types
        *,
        offline: bool = False,  # Read only from cache; missing items raise OfflineMiss
        credential_provider: Callable[[str], Mapping[str, Any] | None] | None = None,  # Optional store credentials
    ):
        self.name = name
        self.options = dict(options or {})
        self.offline = offline
        if credential_provider is not None and not callable(credential_provider):
            raise ConfigError(f"stores.{name}: credential_provider must be callable")
        self.credential_provider = credential_provider
        types = self.option_types()
        unknown = set(self.options) - set(types)
        if unknown:
            raise ConfigError(f"stores.{name}: unknown options {sorted(unknown)} for driver {self.driver}")
        for key, value in self.options.items():
            want = types[key]
            ok = isinstance(value, want) and not (want is not bool and isinstance(value, bool))
            if want is list:
                ok = ok and all(isinstance(v, str) for v in value)
            if not ok:
                raise ConfigError(f"stores.{name}.{key} must be a {_TYPE_NAMES.get(want, want)}")

    def option_types(self) -> dict[str, type | tuple]:  # Each option's name and its type, or a tuple of types
        """The options this driver takes, and the type of each."""
        return {}

    def pin(
        self,
        uri: Uri,  # A physical URI in this store
        cache: Cache,  # The cache, which records what a moving name pointed at
    ) -> Uri:  # The URI with any moving name replaced by a fixed version
        """Replace a moving name, such as a branch, with a fixed version. A store without versions returns uri."""
        return uri

    @abstractmethod
    def stat(
        self,
        uri: Uri,  # A physical URI in this store
        cache: Cache,  # The cache, which offline mode reads
    ) -> Entry:  # The file or the folder at uri; NotFound when there is none
        """Describe one file or folder."""

    @abstractmethod
    def list(
        self,
        uri: Uri,  # A physical URI of a folder in this store
        cache: Cache,  # The cache, which offline mode reads
    ) -> list[Entry]:  # The files and folders directly inside it
        """List a folder, one level deep."""

    @abstractmethod
    def fetch(
        self,
        uri: Uri,  # A physical URI in this store
        cache: Cache,  # The cache, where a remote store copies the file or folder
    ) -> Path:  # A local path that holds the file or folder
        """Return a local path holding a file or folder.

        Remote stores return a copy in the cache; local stores return the file itself.
        """

    def read(
        self,
        uri: Uri,  # A physical URI of a file in this store
        cache: Cache,  # The cache, as for fetch
    ) -> bytes:  # The bytes of the file
        """Fetch a file and return its bytes."""
        return self.fetch(uri, cache).read_bytes()

    def put(
        self,
        uri: Uri,  # The physical URI to write
        src: Path,  # The local file to write
        cache: Cache,  # The cache
    ) -> Entry:  # The file written
        """Write a local file at uri. A store that cannot be written, as this base, raises StoreError."""
        raise StoreError(f"{uri}: store {self.name} ({self.driver}) cannot be written")

    def _provided_credentials(self) -> Mapping[str, Any]:
        """Return injected credentials for this store from credential_provider, or an empty mapping."""
        if self.credential_provider is None:
            return {}
        creds = self.credential_provider(self.name)
        if creds is None:
            return {}
        if not isinstance(creds, Mapping):
            raise StoreError(f"stores.{self.name}: credential_provider must return a mapping or None")
        return creds

    def issue_presigned_read(
        self,
        uri: Uri,  # Physical URI of a file in this store
        cache: Cache,  # Cache used when resolving a commit selector
        *,
        expires_seconds: int = 300,  # Lifetime of the presigned URL in seconds (1 to 86400)
    ) -> str:  # Short-lived HTTPS read URL for remote worker staging
        """Return a short-lived presigned read URL for uri, or raise StoreError when unsupported."""
        if (
            isinstance(expires_seconds, bool)
            or not isinstance(expires_seconds, int)
            or not (1 <= expires_seconds <= 86400)
        ):
            raise StoreError(f"{uri}: expires_seconds must be an integer between 1 and 86400")
        raise StoreError(f"{uri}: store {self.name} ({self.driver}) does not support presigned read URLs")

    def delete(
        self,
        uri: Uri,  # The physical URI of the file to delete
        cache: Cache,  # The cache
    ) -> None:  # Nothing
        """Delete the object at uri. A store that cannot be written, as this base, raises StoreError."""
        raise StoreError(f"{uri}: store {self.name} ({self.driver}) cannot be written")


_TYPE_NAMES = {str: "string", bool: "true or false", list: "list of strings", (int, float): "number"}

DRIVERS: dict[str, type[Store]] = {}  # Each driver class under its name, as register_driver adds them


def register_driver(
    cls: type[Store],  # A Store subclass; its driver attribute is the name it registers under
) -> type[Store]:  # The same class, so this works as a class decorator
    """Register a driver class under its ``driver`` name.

    A later class with the same name replaces the previous registration.
    """
    DRIVERS[cls.driver] = cls
    return cls


def make_store(
    name: str,  # Store name in configuration
    raw: dict,  # Raw store configuration mapping
    *,
    offline: bool = False,  # Read only from cache when True
    credential_provider: Callable[[str], Mapping[str, Any] | None] | None = None,  # Optional store credential lookup
) -> Store:  # Instantiated Store driver
    """Validate raw store configuration and instantiate its registered driver."""
    if not isinstance(raw, dict):
        raise ConfigError(f"stores.{name} must be a mapping")
    options = dict(raw)
    driver = options.pop("driver", name)
    cls = DRIVERS.get(driver)
    if cls is None:
        raise ConfigError(f"stores.{name}: unknown driver {driver!r}; known: {', '.join(sorted(DRIVERS))}")
    return cls(name, options, offline=offline, credential_provider=credential_provider)


DEFAULT_STORES = {
    "file": {"driver": "file"},
    "s3": {"driver": "s3"},
    "github": {"driver": "github"},
    "gs": {"driver": "gcs"},
    "az": {"driver": "azure"},
    "hf": {"driver": "hf"},
}

from . import azure, gcs, github, hf, lakefs, local, s3  # noqa: E402,F401  (registers the drivers)
