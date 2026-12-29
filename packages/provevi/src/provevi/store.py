"""Stores: where the evidence of a run is kept.

A store opens a run and gives a ``RunWriter``. provrun's recorder hands the
writer each event line, stores each large payload through it, and seals it
with the manifest when the run ends. The ``file`` store keeps one folder for
each run::

    <evidence>/events.jsonl            one event on each line, in order
    <evidence>/payloads/<sha256>       large payloads, named by their SHA-256
    <evidence>/manifest.json           written when the run is sealed
"""

from __future__ import annotations

import json
import os
import tempfile
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from .events import sha256_bytes

__all__ = [
    "EvidenceStore",
    "FilePayloadStore",
    "FileRunWriter",
    "FileStore",
    "FolderRecord",
    "JsonlSink",
    "PayloadStore",
    "QueryableEvidenceStore",
    "RunRecord",
    "RunWriter",
    "Sink",
    "check_store_uri",
    "open_store",
    "resolve_store_uri",
]


class Sink(ABC):
    """A place that evidence lines go to."""

    @abstractmethod
    def append(
        self,
        line: str,  # One event line, with no newline
    ) -> None:  # Holds the line, or raises
        """Take one event line."""

    def close(self) -> None:  # Nothing in the base sink
        """Finish: no line comes after. The base sink does nothing."""


class JsonlSink(Sink):
    """Appends each line to a local file, with no buffer in between.

    A line that fails to write is never written later, and a writer that takes a line back can cut it from the
    file. The file is made with mode 0o666 less the umask, as open() makes it."""

    def __init__(
        self,
        path: Path,  # The file to append to; it and its folder are made if missing
    ):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._fd: int | None = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o666)

    def append(
        self,
        line: str,  # One event line; the sink adds the newline
    ) -> None:  # Appends the line; ValueError once the sink is closed
        """Write the line whole, or not at all.

        A short write followed by an error is cut back, so a lost line never joins the next one."""
        if self._fd is None:
            raise ValueError(f"{self.path} is closed")
        data = (line + "\n").encode("utf-8")
        size = os.fstat(self._fd).st_size
        try:
            while data:
                written = os.write(self._fd, data)
                if written <= 0:
                    raise OSError("short write appending evidence line")
                data = data[written:]
        except BaseException:
            os.ftruncate(self._fd, size)
            raise

    def close(self) -> None:  # Flushes and closes the file
        """Flush the file to disk and close it. A second close does nothing."""
        if self._fd is not None:
            fd, self._fd = self._fd, None
            try:
                os.fsync(fd)
            finally:
                os.close(fd)


class PayloadStore(ABC):
    """Abstract content-addressed store for large run payloads, keyed by SHA-256."""

    @abstractmethod
    def put(
        self,
        data: bytes | str,  # The payload; text is stored as UTF-8
    ) -> str:  # The payload's hex SHA-256 digest
        """Store a payload once and return its SHA-256 digest."""

    @abstractmethod
    def get(
        self,
        digest: str,  # The payload's hex SHA-256 digest
    ) -> bytes:  # The stored payload bytes; raises OSError or KeyError when absent
        """Read a stored payload by SHA-256 digest."""

    @abstractmethod
    def names(self) -> list[str]:  # Sorted SHA-256 digests of stored payloads
        """List the SHA-256 digests of all stored payloads."""

    def location(
        self,
        digest: str,  # The payload's hex SHA-256 digest
    ) -> str:  # Logical or filesystem location recorded for this payload
        """Return a location descriptor recorded for a stored payload."""
        return f"payload://{digest}"


def _safe_local_payload_path(
    payloads_dir: Path,
    name: str,
    *,
    check_evidence_ancestors: bool = False,
) -> Path | None:
    """Resolve a confined, non-symlink payload file under payloads_dir, or return None."""
    if not name or "\x00" in name or "/" in name or "\\" in name or name in {".", ".."}:
        return None
    if payloads_dir.is_symlink() or not payloads_dir.is_dir():
        return None
    if check_evidence_ancestors and payloads_dir.name == "payloads":
        ev_dir = payloads_dir.parent
        if ev_dir.is_symlink():
            return None
        if ev_dir.name == "evidence" and ev_dir.parent.is_symlink():
            return None
    target = payloads_dir / name
    if target.is_symlink():
        return None
    resolved = target.resolve()
    if not resolved.is_relative_to(payloads_dir.resolve()) or not resolved.is_file():
        return None
    return resolved


class FilePayloadStore(PayloadStore):
    """Large payloads stored as local files under a folder, each named by its SHA-256."""

    def __init__(
        self,
        root: Path,  # The folder of payloads, made at the first put
    ):
        self.root = root

    def put(
        self,
        data: bytes | str,  # The payload; a text is stored as UTF-8
    ) -> str:  # The payload's SHA-256, which is its file's name
        """Store a payload once. A payload already stored is not written again."""
        raw = data.encode() if isinstance(data, str) else data
        digest = sha256_bytes(raw)
        dest = self.root / digest
        if not dest.exists():
            self.root.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self.root, prefix=".tmp-")
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(raw)
                os.replace(tmp, dest)
            except BaseException:
                Path(tmp).unlink(missing_ok=True)
                raise
        return digest

    def get(
        self,
        digest: str,  # The payload's SHA-256
    ) -> bytes:  # The payload; FileNotFoundError when absent or rejected as unsafe
        """Read a stored payload, rejecting path traversal and symlinks."""
        resolved = _safe_local_payload_path(self.root, digest)
        if resolved is None:
            raise FileNotFoundError(f"payload {digest!r} not found in {self.root}")
        return resolved.read_bytes()

    def names(self) -> list[str]:  # The SHA-256 of each payload, sorted; hidden temporary files are left out
        """List the payloads stored."""
        if not self.root.exists():
            return []
        return sorted(p.name for p in self.root.glob("*") if not p.name.startswith("."))

    def location(
        self,
        digest: str,  # The payload's SHA-256
    ) -> str:  # Resolved local filesystem path of the payload file
        """Return the resolved local path of the payload file under root."""
        return str((self.root / digest).resolve())


class RunWriter(Sink):
    """The evidence of one open run.

    It is the recorder's first sink. An event counts as written only when the writer holds its line."""

    @property
    def writes_local_files(self) -> bool:
        """True when this writer mirrors events.jsonl and manifest.json to local disk files."""
        return False

    @abstractmethod
    def put_payload(
        self,
        data: bytes | str,  # The payload; a text is stored as UTF-8
    ) -> str:  # The payload's SHA-256, which an event's `payload` holds
        """Store a payload of the run once."""

    @abstractmethod
    def get_payload(
        self,
        digest: str,  # The payload's SHA-256
    ) -> bytes:  # The payload
        """Read back a payload of the run."""

    @abstractmethod
    def payload_names(self) -> list[str]:  # The SHA-256 of each payload stored, sorted
        """The payloads of the run, for the manifest."""

    @abstractmethod
    def seal(
        self,
        manifest: dict,  # Manifest with `run_id`, `events`, `last`, `payloads`, `complete` and `problems`
    ) -> None:  # Records the manifest, or raises
        """Record the manifest. Called once, after close."""

    @abstractmethod
    def manifest(self) -> dict:  # The manifest as seal recorded it
        """The manifest recorded by seal."""

    def record_bundle(
        self,
        uri: str | None,  # The URI the bundle was committed at; `None` when it was not committed
        pinned: str | None,  # The URI pinned to the commit; `None` when it was not committed
    ) -> None:  # Records them; nothing in the base class
        """Note where the run's bundle was committed, after the seal.

        A store that keeps no record of runs ignores it."""


class RunRecord(ABC):
    """A sealed or open run as a store holds it, read back for the checks."""

    @abstractmethod
    def lines(self) -> list[str]:  # Each line with no newline
        """The event lines, in order. Raises EvidenceError if they cannot be read."""

    @abstractmethod
    def manifest_bytes(self) -> bytes | None:  # The bytes of the manifest; `None` when the run has none
        """Read the manifest as stored. May raise OSError."""

    @abstractmethod
    def payload_digest(
        self,
        name: str,  # The payload's name: the SHA-256 that an event names it by
    ) -> str | None:  # The SHA-256 of its stored bytes; `None` when there is none
        """Hash the stored payload called name.

        May raise OSError."""

    @abstractmethod
    def payload_files(self) -> tuple[set[str], list[str]]:  # The names, and the problems
        """List the stored payloads, and the entries that are not payloads.

        Each entry that is not a payload, such as a special file, gives a problem."""

    def payload_bytes(
        self,
        name: str,  # The payload's name: its SHA-256
    ) -> bytes | None:  # Its bytes; `None` when there is none, and always in the base class
        """Read the stored payload called name."""
        return None

    def problems(self) -> list[str]:  # One line each; empty in the base class
        """Problems of the store itself that the chain does not show."""
        return []


class FolderRecord(RunRecord):
    """A run's evidence folder, as the ``file`` store writes it."""

    def __init__(
        self,
        folder: Path,  # The run's evidence folder
    ):
        self.folder = Path(folder)

    def lines(self) -> list[str]:  # Each line of `events.jsonl`, with no newline
        """The event lines, in order. Raises EvidenceError if events.jsonl cannot be read."""
        from .checks import _lines

        return _lines(self.folder)

    def manifest_bytes(self) -> bytes | None:  # The bytes of `manifest.json`; `None` when it is missing
        """The manifest as the folder holds it. May raise OSError."""
        path = self.folder / "manifest.json"
        return path.read_bytes() if path.exists() else None

    def payload_digest(
        self,
        name: str,  # The payload's name under `payloads/`: its SHA-256
    ) -> str | None:  # The SHA-256 of the file's bytes; `None` when it is missing
        """Hash the payload file called name. May raise OSError."""
        resolved = _safe_local_payload_path(self.folder / "payloads", name, check_evidence_ancestors=True)
        if resolved is None:
            return None
        return sha256_bytes(resolved.read_bytes())

    def payload_bytes(
        self,
        name: str,  # The payload's name under `payloads/`: its SHA-256
    ) -> bytes | None:  # The file's bytes; `None` when it is not a regular file
        """Read the payload file called name, rejecting symlinks and path traversal."""
        resolved = _safe_local_payload_path(self.folder / "payloads", name, check_evidence_ancestors=True)
        return resolved.read_bytes() if resolved is not None else None

    def payload_files(self) -> tuple[set[str], list[str]]:  # The paths under `payloads/`, and the problems
        """List the files under payloads/, and the entries that are not files.

        Hidden names are left out. Each entry that is not a regular file or a link, and each folder that
        cannot be read, gives a problem."""
        from .checks import _files

        present, odd = _files(self.folder / "payloads")
        # The store leaves out hidden names, such as its own temporary files and
        # a .DS_Store that macOS writes, so the check leaves them out too.
        return {rel for rel in present if not rel.startswith(".")}, odd


class EvidenceStore(ABC):
    """Where runs keep their evidence. One store can hold many runs."""

    @abstractmethod
    def open_run(
        self,
        run_id: str,  # The new run's ID
        folder: Path,  # The run's evidence folder, which holds the bundle files that provrun commits through provcat
    ) -> RunWriter:  # The writer of the run's evidence
        """Open the evidence of a new run."""

    # A store that only writes need not read back; the checks then read the
    # files in the run folder.

    def read_run(
        self,
        run_id: str,  # The run's ID
        folder: Path | None = None,  # The run's evidence folder, for a store that keeps payloads there
    ) -> RunRecord:  # The run as the store holds it
        """Read the evidence of a run back.

        Raises RunNotFound, or CannotReadBack for a store that only writes, as the base class does."""
        from .errors import CannotReadBack

        raise CannotReadBack(f"{self!r} cannot read a run back")

    def list_runs(self) -> list[str]:  # The run IDs
        """List the run IDs in the store, oldest first.

        The base class raises CannotReadBack."""
        from .errors import CannotReadBack

        raise CannotReadBack(f"{self!r} cannot list its runs")

    def run_folder(
        self,
        run_id: str,  # The run's ID
    ) -> Path | None:  # The run folder; `None` when the store does not know it, and always in the base class
        """Find the run folder, which holds the run's outputs."""
        return None

    def storage_path(self) -> Path | None:  # Local storage file path, or None for non-file/remote stores
        """Return the local filesystem path backing this store, or None when not backed by a single local file."""
        return None

    def storage_uri(self) -> str | None:  # Canonical store URI such as file or sqlite:///..., or None
        """Return the store URI describing this evidence store, or None when unavailable."""
        return None

    def uses_external_payloads(self) -> bool:  # True when payloads live outside local per-run folders
        """Return True when this store reads payloads from a backend outside per-run local folders."""
        return self.storage_path() is None


class QueryableEvidenceStore(EvidenceStore):
    """Indexed evidence store supporting cross-run lineage, evaluation, assessment, and Elo queries.

    Consumers such as ``provevi`` CLI, ``provrun`` judges/sweeps, and ``provui`` depend on this
    interface rather than inspecting concrete SQLite internals."""

    @abstractmethod
    def open_writable(self) -> QueryableEvidenceStore:  # Writable handle to this evidence store
        """Return a writable handle to this evidence store."""

    @abstractmethod
    def runs_reading(
        self,
        uri: str,  # A logical URI, or a pinned version of it
    ) -> list[str]:  # The run IDs, sorted
        """List the runs that staged a URI as an input."""

    @abstractmethod
    def runs_of_experiment(
        self,
        experiment: str,  # An experiment's URI or name, or a pinned URI for one version
    ) -> list[str]:  # The run IDs, sorted
        """List the runs of one experiment, or of one pinned version of it."""

    @abstractmethod
    def runs_of_project(
        self,
        project: str,  # A project URI, such as project://acme/risk/prod/revenue-assistant
    ) -> list[str]:  # The run IDs, sorted
        """List the runs belonging to one project URI."""

    @abstractmethod
    def runs_of_app(
        self,
        app: str,  # A user-facing 5-segment app:// URI
    ) -> list[str]:  # The run IDs, sorted
        """List the runs associated with one 5-segment app:// URI."""

    @abstractmethod
    def runs_of_session(
        self,
        session_id: str,  # Multi-turn conversation or interaction session identifier
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List the runs sharing one session identifier."""

    def runs_of_surface(
        self,
        surface: str,  # Invocation surface identifier such as "cli", "react_app", or "api"
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List the runs recorded with one invocation surface."""
        clean = surface.strip() if isinstance(surface, str) else ""
        if not clean:
            return []
        matched: list[tuple[str, str]] = []
        for rid in self.list_runs():
            row = self.run(rid)
            if row is not None:
                raw_surface = row.get("surface")
                if isinstance(raw_surface, str) and raw_surface.strip() == clean:
                    matched.append((str(row.get("started_at") or ""), rid))
        matched.sort()
        return [rid for _, rid in matched]

    def runs_of_execution(
        self,
        execution_id: str,  # Orchestrator execution ID linking multi-attempt runs
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List run IDs belonging to ``execution_id`` ordered by ``started_at``, then ``run_id``.

        The base implementation scans ``list_runs()`` and ``run()``, skips missing rows, and
        returns ``[]`` for blank or non-string input. Indexed stores such as ``SqliteStore``
        override it with a direct query.
        """
        clean = execution_id.strip() if isinstance(execution_id, str) else ""
        if not clean:
            return []
        matched: list[tuple[str, str]] = []
        for rid in self.list_runs():
            row = self.run(rid)
            if row is not None:
                raw_eid = row.get("execution_id")
                if isinstance(raw_eid, str) and raw_eid.strip() == clean:
                    matched.append((str(row.get("started_at") or ""), rid))
        matched.sort()
        return [rid for _, rid in matched]

    @abstractmethod
    def runs_of_profile(
        self,
        profile_uri: str,  # Logical profile:// folder URI (selector stripped automatically)
    ) -> list[str]:  # Matching run IDs, sorted
        """List the runs pinned to a governance profile URI."""

    @abstractmethod
    def runs_of_model(
        self,
        model_uri: str,  # Logical model:// URI (selector stripped automatically)
        *,
        pinned_model_id: str | None = None,  # Optional serving model ID for tenant-scoped fallback matches
        org: str | None = None,  # Required org scope for pinned_model_id fallback matches
        env: str | None = None,  # Required env scope for pinned_model_id fallback matches
    ) -> dict[str, list[str]]:  # Mapping with exact_uri and pinned_model_id sorted run ID lists
        """Find runs that executed a cataloged model URI or matching serving model ID."""

    def runs_of_image(
        self,
        image_uri: str,  # Logical image:// URI (selector stripped automatically)
        *,
        image_digest: str | None = None,  # Optional sha256:... OCI digest for org/env-scoped fallback matches
        org: str | None = None,  # Required org scope for image_digest fallback matches
        env: str | None = None,  # Required env scope for image_digest fallback matches
    ) -> dict[str, list[str]]:  # Mapping with exact_uri and image_digest sorted run ID lists
        """Find runs that executed a cataloged image URI or matching org/env-scoped OCI digest."""
        return {"exact_uri": [], "image_digest": []}

    @abstractmethod
    def model_usage(
        self,
        run_ids: list[str] | tuple[str, ...],  # Caller-supplied, broker-approved run IDs to aggregate
    ) -> dict[str, Any]:  # Usage summary with run_count, call_count, cost_usd and token totals
        """Aggregate model call counts, token usage, and USD cost across run_ids."""

    @abstractmethod
    def runs_of_experiments(
        self,
        experiments: list[str] | tuple[str, ...],  # Experiment URIs or names to query together
    ) -> list[str]:  # The run IDs across those experiments, ordered chronologically
        """List the runs across several experiments in chronological order."""

    @abstractmethod
    def runs_of_agent(
        self,
        agent: str,  # An agent class, such as `acme/demo/dev/revenue-agent`
        version: str | None = None,  # The SHA-256 of a version's spec, or the start of it; `None` for every version
    ) -> list[str]:  # The run IDs, sorted
        """List the runs of an agent class, optionally narrowed to one version hash prefix."""

    @abstractmethod
    def runs_of_agent_uri(
        self,
        agent_uri: str,  # Logical agent:// folder URI (selector and trailing slash ignored)
    ) -> list[str]:  # Matching run IDs, sorted
        """List the runs whose run_created metadata references agent_uri or agent_pinned."""

    @abstractmethod
    def runs_of_span(
        self,
        span_id: str,  # OpenTelemetry or evidence span identifier
    ) -> list[str]:  # Distinct owning run IDs, sorted
        """List the run IDs that recorded events for span_id."""

    @abstractmethod
    def experiments(
        self,
        *,
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Deprecated alias for project filter
        exp_type: str | None = None,  # Optional compatibility type tag filter
    ) -> list[dict]:  # `id`, `uri`, `project`, `app`, `type`, `first_run`, `created_at`, `versions` and `runs`
        """List experiments recorded in the store."""

    @abstractmethod
    def comparable_experiments(
        self,
        experiment: str,  # An experiment's URI or name
    ) -> list[dict]:  # Other experiments sharing the same project or compatibility type, by ID
        """List other experiments comparable to experiment."""

    @abstractmethod
    def experiment(
        self,
        experiment: str,  # An experiment's URI or name; a selector is ignored
    ) -> dict | None:  # Experiment dict with `versions` and their `runs`, or `None` if absent
        """Return one experiment and its versions, or None when absent."""

    @abstractmethod
    def agents(self) -> list[dict]:  # `id`, `first_run`, `created_at`, `versions` and `runs` of each, by ID
        """List every agent class recorded in the store."""

    @abstractmethod
    def agent(
        self,
        agent: str,  # An agent class: org/domain/env/name
    ) -> dict | None:  # Agent dict with `versions` and their `runs`, or `None` if absent
        """Return one agent class and its versions, or None when absent."""

    @abstractmethod
    def run(
        self,
        run_id: str,  # The run's ID
    ) -> dict | None:  # The columns of the run's row and `params`; `None` when there is no such run
        """Return the summary record of one run, or None when absent."""

    @abstractmethod
    def access(
        self,
        run_id: str,  # The run's ID
    ) -> list[dict]:  # `seq`, `time`, `decision` (`granted` or `denied`), `uri`, `mode` and `reason` of each
        """Return the access grants and denials recorded for one run."""

    @abstractmethod
    def inputs(
        self,
        run_id: str,  # The run's ID
    ) -> list[dict]:  # `seq`, `uri`, `pinned`, `sha256`, `agent_path` and optional `role` of each
        """Return the inputs staged for one run."""

    @abstractmethod
    def child_runs(
        self,
        run_id: str,  # Parent run ID
    ) -> list[str]:  # Child run IDs ordered by start time
        """List the direct child runs spawned by run_id."""

    @abstractmethod
    def record_assessment(
        self,
        *,
        target_kind: str,  # Either "run" or "span"
        target_id: str,  # Run ID or span ID being assessed
        name: str,  # Rubric or metric name, such as "accuracy"
        value: Any,  # JSON-serializable score, boolean or categorical label
        rationale: str | None = None,  # Optional explanation for the assessment
        source: str = "human",  # Provenance source: human, judge, code or imported
        created_by: str | None = None,  # Actor email or judge model identifier
        metadata: dict[str, Any] | None = None,  # Optional structured metadata (scale, judge_run_id)
        assessment_id: str | None = None,  # Optional explicit ID; None generates asmt-<hex>
    ) -> dict[str, Any]:  # Recorded assessment dictionary
        """Record one assessment on a run or span."""

    @abstractmethod
    def assessments(
        self,
        *,
        run_id: str | None = None,  # Filter to assessments on run_id or its spans
        target_kind: str | None = None,  # Optional filter: "run" or "span"
        target_id: str | None = None,  # Optional exact target ID filter
        name: str | None = None,  # Optional metric name filter
        source: str | None = None,  # Optional source filter (human, judge, code, imported)
        experiment: str | None = None,  # Optional experiment URI or ID filter
    ) -> list[dict[str, Any]]:  # Matching assessments ordered by created_at, id
        """Query assessments matching the given filters."""

    @abstractmethod
    def assessment_target(
        self,
        assessment_id: str,  # Assessment identifier
    ) -> tuple[str, str] | None:  # `(target_kind, target_id)` tuple, or None when absent
        """Return the target kind and ID for an assessment, or None when absent."""

    @abstractmethod
    def delete_assessment(
        self,
        assessment_id: str,  # ID of the assessment to delete
    ) -> bool:  # True if an assessment row was removed
        """Delete one assessment by ID."""

    @abstractmethod
    def record_pairwise(
        self,
        *,
        question_key: str,  # Prompt or question identifier shared by both runs
        run_a: str,  # First compared run ID
        run_b: str,  # Second compared run ID
        winner: str,  # One of PAIRWISE_WINNERS: a, b, tie, both_bad
        experiment: str | None = None,  # Optional experiment URI or ID; defaults to run_a's experiment
        rationale: str | None = None,  # Optional human or judge rationale
        created_by: str | None = None,  # Actor or judge identifier
        vote_id: str | None = None,  # Optional explicit ID; None generates pair-<hex>
    ) -> dict[str, Any]:  # Recorded pairwise vote dictionary
        """Record one blind pairwise A/B vote between two runs."""

    @abstractmethod
    def pairwise_votes(
        self,
        *,
        experiment: str | None = None,  # Optional experiment URI or ID filter
        question_key: str | None = None,  # Optional question key filter
        run_id: str | None = None,  # Optional filter for votes involving run_id
    ) -> list[dict[str, Any]]:  # Matching pairwise votes in chronological order
        """List pairwise votes matching the given filters."""

    @abstractmethod
    def elo_ratings(
        self,
        *,
        experiment: str | None = None,  # Optional experiment filter
        group_by: str = "agent",  # Player key: "agent", "model" or "run"
    ) -> list[dict[str, Any]]:  # Ranked Elo leaderboard rows
        """Compute chronological Elo ratings from recorded pairwise votes."""

    @abstractmethod
    def summary(
        self,
        *,
        org: str | None = None,  # Optional org filter
        domain: str | None = None,  # Optional domain filter
        env: str | None = None,  # Optional environment filter
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Optional user-facing app:// or legacy project URI filter
        experiment: str | None = None,  # Optional experiment URI or ID filter
        actor: str | None = None,  # Optional actor filter
    ) -> dict[str, Any]:  # Aggregated run counts, tokens, USD cost, latency percentiles, scores and agreement
        """Return aggregated metrics across matching runs."""


class FileRunWriter(RunWriter):
    """The ``file`` store's writer for events.jsonl, payloads/ and manifest.json in the run's evidence folder."""

    def __init__(
        self,
        folder: Path,  # The run's evidence folder; made if missing
        *,
        payloads: PayloadStore | None = None,  # Custom payload store; None uses FilePayloadStore under folder/payloads
    ):
        self.folder = folder
        self.events = JsonlSink(folder / "events.jsonl")
        self.payloads: PayloadStore = payloads if payloads is not None else FilePayloadStore(folder / "payloads")

    @property
    def writes_local_files(self) -> bool:
        """True because FileRunWriter writes events.jsonl and manifest.json to disk."""
        return True

    def append(
        self,
        line: str,  # One event line, with no newline
    ) -> None:  # Appends the line; ValueError once the writer is closed
        """Append the line to events.jsonl, whole or not at all."""
        self.events.append(line)

    def close(self) -> None:  # Flushes and closes events.jsonl
        """Flush events.jsonl to disk and close it."""
        self.events.close()

    def put_payload(
        self,
        data: bytes | str,  # The payload; a text is stored as UTF-8
    ) -> str:  # The payload's SHA-256, its file's name under `payloads/`
        """Store a payload once under payloads/."""
        return self.payloads.put(data)

    def get_payload(
        self,
        digest: str,  # The payload's SHA-256
    ) -> bytes:  # The payload; OSError when it is not stored
        """Read a payload from payloads/."""
        return self.payloads.get(digest)

    def payload_names(self) -> list[str]:  # The SHA-256 of each payload, sorted
        """The payloads under payloads/."""
        return self.payloads.names()

    def seal(
        self,
        manifest: dict,  # The manifest the recorder made
    ) -> None:  # Writes manifest.json, as indented JSON
        """Write the manifest to manifest.json."""
        (self.folder / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    def manifest(self) -> dict:  # The manifest that manifest.json holds
        """Read manifest.json back."""
        return json.loads((self.folder / "manifest.json").read_text())


class FileStore(EvidenceStore):
    """The ``file`` store: each run's evidence in files in its own folder."""

    def __init__(
        self,
        root: str | Path | None = None,  # Runs root to search; `None` uses the default runs root
    ):
        self.root = root

    def __repr__(self) -> str:
        return f"FileStore({self.root!r})"

    def storage_uri(self) -> str | None:  # Canonical store URI `"file"`
        """Return the canonical store URI for the local file store."""
        return "file"

    def uses_external_payloads(self) -> bool:  # False because FileStore keeps payloads in per-run folders
        """Return False because FileStore stores payloads inside each run's local evidence folder."""
        return False

    def open_run(
        self,
        run_id: str,  # The new run's ID; the file store does not use it
        folder: Path,  # The run's evidence folder, where the files go
    ) -> RunWriter:  # A `FileRunWriter` on the folder
        """Open the evidence of a new run in its folder."""
        return FileRunWriter(folder)

    def read_run(
        self,
        run_id: str,  # The run's ID, a folder under the runs root; not used when folder is given
        folder: Path | None = None,  # The run's evidence folder; `None` to find it under the runs root
    ) -> RunRecord:  # A `FolderRecord` on the evidence folder
        """Read a run's evidence folder back.

        Without folder, it raises RunNotFound when there is no run with that ID under the runs root."""
        from .runs import find_run

        return FolderRecord(folder if folder is not None else find_run(run_id, self.root, ids_only=True) / "evidence")

    def list_runs(self) -> list[str]:  # The run IDs under the runs root, oldest first
        """List the runs under the runs root, as ``list_runs`` does."""
        from .runs import list_runs

        return list_runs(self.root)

    def run_folder(
        self,
        run_id: str,  # The run's ID
    ) -> Path | None:  # The run folder under the runs root; `None` when there is no such run
        """Find the run's folder under the runs root."""
        from .errors import RunNotFound
        from .runs import find_run

        try:
            return find_run(run_id, self.root, ids_only=True)
        except RunNotFound:
            return None


def check_store_uri(
    uri: str,  # A store URI, such as `file` or `sqlite:///evidence.db`
) -> None:  # Returns when uri names a store; ProveviError otherwise
    """Check that a URI names a store, and open nothing.

    A store URI is ``file``, or ``sqlite:///path`` with no query or fragment. Raises ProveviError for any
    other."""
    from .errors import ProveviError

    if uri in ("file", "file:"):
        return
    if uri.startswith("sqlite:"):
        if not uri.startswith("sqlite:///") or uri == "sqlite:///" or uri == "sqlite:////":
            raise ProveviError(f"{uri!r} is not a sqlite URI; write sqlite:///relative.db or sqlite:////absolute.db")
        if "?" in uri or "#" in uri:
            raise ProveviError(f"{uri!r} has a query or a fragment; a sqlite store URI takes only a path")
        return
    raise ProveviError(f"{uri!r} names no store; use file or sqlite:///path")


def resolve_store_uri(
    uri: str | None = None,  # Explicit `--store` URI, or `None` when omitted on the CLI
) -> str | None:  # Effective store URI, or `None` to fall back to the file store
    """Resolve the effective store URI from an explicit flag or `PROVEVI_STORE`.

    Precedence: explicit ``uri`` (including ``file``), then ``PROVEVI_STORE``, else ``None``.
    """
    if uri is not None:
        return uri
    env_store = (os.environ.get("PROVEVI_STORE") or "").strip()
    if env_store:
        return env_store
    return None


def open_store(
    uri: str | None,  # `file`, or `None`, for the file store, or `sqlite:///path` for a SQLite file
    root: str | Path | None = None,  # The runs root of the file store; `None` for the default runs root
    *,
    create: bool = True,  # Create or migrate a SQLite file; False opens an existing one read-only
) -> EvidenceStore:  # A `FileStore` or a `SqliteStore`
    """Open the store a URI names.

    ``sqlite:///evidence.db`` is relative to the current folder when the store opens, and
    ``sqlite:////var/evidence.db`` is absolute, as in SQLAlchemy and MLflow; ``~`` is the home folder. Raises
    ProveviError."""
    if uri is None:
        return FileStore(root)
    check_store_uri(uri)
    if uri.startswith("sqlite:"):
        from .sqlite import SqliteStore

        return SqliteStore(uri.removeprefix("sqlite:///"), create=create)
    return FileStore(root)
