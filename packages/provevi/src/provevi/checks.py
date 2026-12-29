"""Checks of a run's evidence, its outputs and its committed bundle.

Each check returns a list of problems; an empty list means it passes. No
check prints or exits, so a program can call them as ``prove`` does.
"""

from __future__ import annotations

import json
import os
import re
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from .errors import EvidenceError, ProveviError
from .events import EvidenceEvent, sha256_bytes

__all__ = [
    "ENDINGS",
    "RunCheck",
    "bundle_pin",
    "read_bundle_file",
    "read_events",
    "verify",
    "verify_against",
    "verify_bundle",
    "verify_experiment",
    "verify_outputs",
    "verify_run",
    "verify_store_copy",
]

if TYPE_CHECKING:
    from provcat import Catalog

    from .store import EvidenceStore, RunRecord

#: The events that end a run. A run's evidence starts with run_created and ends with one of these.
ENDINGS = ("run_completed", "run_failed", "run_paused")


_SHA256 = re.compile(r"[0-9a-f]{64}")


def _lines(folder: Path) -> list[str]:
    """The lines of events.jsonl. Raises EvidenceError if it cannot be read."""
    path = folder / "events.jsonl"
    try:
        text = path.read_bytes().decode("utf-8")
    except FileNotFoundError:
        raise EvidenceError(f"{path} is missing") from None
    except (OSError, UnicodeDecodeError) as e:
        raise EvidenceError(f"cannot read {path}: {e}") from e
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    return lines


def read_events(
    folder: Path,  # A run's evidence folder, which holds `events.jsonl`
) -> list[EvidenceEvent]:  # Its events, in the order of the lines
    """Read the events of an evidence folder.

    Raises EvidenceError if events.jsonl cannot be read, or at a line that is not an event."""
    events = []
    for n, line in enumerate(_lines(folder)):
        try:
            events.append(EvidenceEvent.from_line(line))
        except (ValueError, TypeError) as e:
            raise EvidenceError(f"line {n}: not an event: {e}") from e
    return events


def _files(folder: Path) -> tuple[set[str], list[str]]:
    """The relative paths under folder, and a problem for each entry that is
    neither a file, a folder nor a link, and for each folder that cannot be
    read. Links to folders are not followed."""
    present: set[str] = set()
    problems: list[str] = []
    if folder.is_symlink():
        return present, [f"{folder.name} is a symlink"]
    if not folder.is_dir():
        return present, problems

    def unreadable(e: OSError) -> None:
        """Record an unreadable directory error as a problem."""
        rel = Path(e.filename).relative_to(folder).as_posix() if e.filename else "?"
        problems.append(f"{folder.name} {rel} cannot be read")

    for top, dirs, files in os.walk(folder, onerror=unreadable):
        here = Path(top)
        for name in files + [d for d in dirs if (here / d).is_symlink()]:
            f = here / name
            rel = f.relative_to(folder).as_posix()
            present.add(rel)
            if not f.is_symlink() and not f.is_file():
                problems.append(f"{folder.name} {rel} is not a regular file")
    return present, problems


def _digest(path: Path) -> str | None:
    """Return the SHA-256 hex digest of a file, or None if it cannot be read."""
    try:
        return sha256_bytes(path.read_bytes())
    except OSError:
        return None


def verify(
    folder: Path | RunRecord,  # An evidence folder, or a run that a store reads back
    run_id: str | None = None,  # The run the events must be of; `None` to accept any one run
) -> list[str]:  # The problems found; empty when it verifies
    """Check that a run's evidence is consistent and whole.

    It checks the chain, the sequence, the payloads and the manifest. It also checks that the evidence is
    the whole record of one run, with run_created first and one ending event last. The event count and
    payloads must match the manifest, and every event must match the given run ID, if one is given. A
    malformed folder gives problems, never an exception.

    The check proves that the folder is consistent. Someone who can write the folder can still write a
    consistent false record. To rule that out, compare the folder with the bundle committed in the store,
    which ``verify_against`` does."""
    from .store import FolderRecord, RunRecord

    record = folder if isinstance(folder, RunRecord) else FolderRecord(Path(folder))
    problems: list[str] = []
    try:
        lines = record.lines()
    except EvidenceError as e:
        return [str(e)]
    prev = None
    expected = run_id
    run_id = None
    types: list[str] = []
    next_seq = 0  # after a gap, counting goes on from the seq found, so a gap is reported once
    for n, line in enumerate(lines):
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError) as e:
            problems.append(f"line {n}: not an event: {e}")
            prev = sha256_bytes(line.encode())
            continue
        if event.line() != line:
            problems.append(f"line {n}: not in canonical form")
        if event.seq != next_seq:
            problems.append(f"line {n}: seq is {event.seq}, not {next_seq}")
        next_seq = event.seq + 1 if isinstance(event.seq, int) else next_seq + 1
        if event.prev != prev:
            problems.append(f"line {n}: the chain is broken")
        types.append(event.type)
        run_id = run_id or event.run_id
        if event.run_id != run_id:
            problems.append(f"line {n}: run {event.run_id}, not {run_id}")
        if event.payload is not None:
            if not isinstance(event.payload, str) or not _SHA256.fullmatch(event.payload):
                problems.append(f"line {n}: payload {event.payload!r} is not a SHA-256")
            else:
                try:
                    digest = record.payload_digest(event.payload)
                except (OSError, EvidenceError) as e:
                    problems.append(f"line {n}: cannot read payload {event.payload}: {e}")
                else:
                    if digest is None:
                        problems.append(f"line {n}: payload {event.payload} is missing")
                    elif digest != event.payload:
                        problems.append(f"line {n}: payload {event.payload} was changed")
        prev = sha256_bytes(line.encode())
    if expected is not None and run_id != expected:
        problems.append(f"the events are of run {run_id}, not {expected}")
    if not types or types[0] != "run_created":
        problems.append("the first event is not run_created")
    if not types or types[-1] not in ENDINGS:
        problems.append("the last event is not run_completed, run_failed or run_paused")
    if sum(t in ENDINGS for t in types) > 1:
        problems.append("the run ends more than once")
    try:
        problems += record.problems()
        raw = record.manifest_bytes()
        present, odd = record.payload_files()
    except EvidenceError as e:
        return problems + [str(e)]
    except OSError:
        return problems + ["manifest.json cannot be read"]
    if raw is None:
        return problems + ["manifest.json is missing; the run did not close"]
    try:
        manifest = json.loads(raw)
    except (ValueError, RecursionError):
        return problems + ["manifest.json is not JSON"]
    if not isinstance(manifest, dict):
        return problems + ["manifest.json is not a JSON object"]
    if manifest.get("last") != prev:
        problems.append("the manifest does not end where the events end")
    if manifest.get("events") != len(lines):
        problems.append(f"the manifest counts {manifest.get('events')} events, and there are {len(lines)}")
    if manifest.get("run_id") != run_id:
        problems.append(f"the manifest is of run {manifest.get('run_id')}, not {run_id}")
    if not manifest.get("complete", False):
        lost = manifest.get("problems")
        problems.append(
            "the recorder lost events: " + ("; ".join(map(str, lost)) if isinstance(lost, list) else str(lost))
        )
    problems += sorted(odd)
    listed = manifest.get("payloads")
    if isinstance(listed, list):
        listed = set(map(str, listed))
        problems += [f"payload {rel} is not in the manifest" for rel in sorted(present - listed)]
        problems += [f"payload {rel} is in the manifest, and missing" for rel in sorted(listed - present)]
    elif "payloads" in manifest:
        problems.append("the manifest's payloads is not a list")
    return problems


def verify_against(
    folder: Path,  # The local evidence folder
    events: bytes,  # The bytes of `events.jsonl` in the committed bundle
    manifest: bytes,  # The bytes of `manifest.json` in the committed bundle
) -> list[str]:  # A problem for each of the two files that differs; empty when both are the same
    """Compare the local evidence with the committed bundle.

    A difference means that one of them was changed."""
    problems = []
    for name, committed in (("events.jsonl", events), ("manifest.json", manifest)):
        try:
            same = (folder / name).read_bytes() == committed
        except OSError:
            same = False
        if not same:
            problems.append(f"{name} differs from the committed bundle")
    return problems


def verify_outputs(
    run_folder: Path,  # The run folder, which holds `evidence/` and `output/`
) -> list[str]:  # The problems found; empty when the outputs match the evidence
    """Check that the files in output/ are exactly the recorded outputs.

    Each must have its recorded bytes, be a regular file, and be recorded once. An output event names its file
    by its reference, ``<run URI>/output/<path>``."""
    problems = []
    try:
        events = read_events(run_folder / "evidence")
    except EvidenceError as e:
        return [str(e)]
    recorded: dict[str, str] = {}
    for e in events:
        if e.type != "output_artifact_created":
            continue
        digest = e.data.get("sha256")
        marker = f"/{e.run_id}/output/"
        names = [r.split(marker, 1)[1] for r in e.refs if marker in r]
        if not isinstance(digest, str):
            problems.append(f"line {e.seq}: the output event has no sha256")
            continue
        if len(names) != 1 or not names[0] or ".." in names[0].split("/") or names[0].startswith("/"):
            problems.append(f"line {e.seq}: the output event names no one output of the run")
            continue
        rel = names[0]
        if rel in recorded:
            problems.append(f"output {rel} is recorded more than once")
        recorded[rel] = digest
    out = run_folder / "output"
    present, odd = _files(out)
    for rel in sorted(present - set(recorded)):
        problems.append(f"output {rel} is not in the evidence")
    problems += sorted(odd)
    for rel, digest in sorted(recorded.items()):
        f = out / rel
        if rel not in present:
            problems.append(f"output {rel} is missing")
        elif f.is_symlink() or not f.is_file() or _digest(f) != digest:
            problems.append(f"output {rel} was changed")
    return problems


def bundle_pin(
    run_folder: Path,  # The run folder, which may hold `bundle.json`
    given: str | None = None,  # The pinned URI of the bundle, given from outside the folder
) -> str | None:  # The pinned URI to compare with; `None` when neither names one
    """Find the pinned bundle to compare a run with.

    It is the one given, if there is one, else the one that bundle.json names. bundle.json is in the run
    folder, so whoever can change the folder can remove it or point it elsewhere; a commit given from outside
    the folder does not have that weakness. Raises EvidenceError if bundle.json cannot be read."""
    if given:
        return given
    record = run_folder / "bundle.json"
    if record.is_symlink():
        raise EvidenceError("bundle.json is a symlink")
    if not record.exists():
        return None
    try:
        named = json.loads(record.read_bytes())
    except (OSError, ValueError) as e:
        raise EvidenceError(f"bundle.json is not JSON: {e}") from e
    if not isinstance(named, dict):
        raise EvidenceError("bundle.json is not a JSON object")
    pinned = named.get("pinned")
    if pinned is not None and not isinstance(pinned, str):
        raise EvidenceError('bundle.json does not name a bundle with a string "pinned"')
    return pinned


def read_bundle_file(
    catalog: Catalog,  # Open provcat Catalog used to read the pinned bundle
    pinned_bundle: str,  # Pinned bundle URI (?at=commit:<id>) of a sealed run
    rel_path: str,  # Relative POSIX path inside the bundle, e.g. "output/response.txt"
) -> bytes | None:  # File bytes when present, or None when missing
    """Read one file inside a committed run bundle through ``catalog.fs()``."""
    from provcat import NotFound, ProvcatError, parse

    clean = rel_path.strip().lstrip("/")
    if not clean:
        raise EvidenceError("bundle file path must not be empty")
    parts = clean.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise EvidenceError(f"invalid relative bundle path {rel_path!r}")
    try:
        target = parse(pinned_bundle)
        if target.selector is None:
            raise EvidenceError(f"bundle URI {pinned_bundle!r} is not pinned; expected ?at= selector")
        for seg in parts:
            target = target.child(seg)
    except ProvcatError as e:
        raise EvidenceError(f"invalid bundle URI {pinned_bundle!r}: {e}") from e
    fs = catalog.fs(register=False)
    try:
        with fs.open(str(target), "rb") as f:
            return f.read()
    except (FileNotFoundError, IsADirectoryError, NotFound):
        return None


def verify_bundle(
    run_folder: Path,  # The run folder, whose `evidence/` is compared
    pinned: str | None,  # The pinned URI of the committed bundle, with `?at=`; `None` when there is none
    catalog: Catalog | Callable[[], Catalog] | None,  # Catalog or opener, called only when a bundle exists
    *,
    require: bool = False,  # Give a problem when there is no bundle to compare with
) -> list[str]:  # Problems found; empty when the evidence matches or no bundle is required
    """Compare a run's evidence with its committed bundle, read through the catalog.

    A bad URI, an unpinned URI, a missing catalog, a catalog that does not open and a bundle that cannot be
    read each give a problem."""
    if not pinned:
        return ["no committed bundle to compare with, and a bundle is required"] if require else []
    from provcat import ProvcatError, parse

    try:
        uri = parse(pinned)
    except ProvcatError as e:
        return [f"the bundle {pinned} is not a catalog URI: {e}"]
    if uri.selector is None:
        return [f"the bundle {pinned} is not pinned; give the URI with ?at= from the commit"]
    if catalog is None:
        return [f"no catalog was given to read the committed bundle {pinned}"]
    try:
        if callable(catalog):
            catalog = catalog()
    except Exception as e:
        return [f"cannot open the catalog to read the committed bundle {pinned}: {e}"]
    try:
        base = uri.child("evidence")
        events = catalog.read(base.child("events.jsonl"))
        manifest = catalog.read(base.child("manifest.json"))
    except Exception as e:
        return [f"cannot read the committed bundle {pinned}: {e}"]
    return verify_against(run_folder / "evidence", events, manifest)


@dataclass
class RunCheck:
    """The result of ``verify_run``."""

    run_id: str  # The run checked: the name of its folder
    problems: list[str] = field(default_factory=list)  # The problems found; empty when the run verifies
    pinned: str | None = None  # the committed bundle compared with, if any
    experiment: str | None = None  # the pinned experiment checked, if the run names one

    @property
    def ok(self) -> bool:
        """Whether the run verified with no problems."""
        return not self.problems

    def to_dict(self) -> dict:  # `run_id`, `ok`, `problems`, `pinned` and `experiment`
        """The result as a dict that JSON can hold, with ``ok`` beside the fields."""
        return {
            "run_id": self.run_id,
            "ok": self.ok,
            "problems": self.problems,
            "pinned": self.pinned,
            "experiment": self.experiment,
        }


def verify_store_copy(
    run_folder: Path,  # The run folder; its name is the run ID
    store: EvidenceStore,  # The store that holds the run
    *,
    verified_pinned: str | None = None,  # Pinned catalog bundle URI when verified without local disk
) -> list[str]:  # Problems (`in the store:` for store copy); empty if store cannot read back
    """Check a run as the store holds it, against its run folder.

    The store's copy must verify, and the files in the run's evidence folder, which are its bundle, must be
    the same as the store's. For a store that records the bundle, the record must match bundle.json."""
    from .errors import CannotReadBack, ProveviError

    run_id = Path(run_folder).name
    ev = Path(run_folder) / "evidence"
    try:
        record = store.read_run(run_id, folder=ev)
    except CannotReadBack:
        return []  # a store that only writes leaves the check to the folder
    except ProveviError as e:  # RunNotFound, or a file that cannot be read
        return [f"in the store: {e}"]
    try:
        problems = [f"in the store: {p}" for p in verify(record, run_id=run_id)]
        if problems:
            return problems
        events = "".join(f"{line}\n" for line in record.lines()).encode()
        manifest = record.manifest_bytes()
        from .store import QueryableEvidenceStore

        stored = store.run(run_id) if isinstance(store, QueryableEvidenceStore) else None
    except ProveviError as e:
        return [f"in the store: {e}"]
    for name, want in (("events.jsonl", events), ("manifest.json", manifest)):
        try:
            same = (ev / name).read_bytes() == want
        except OSError:
            same = False
        if not same:
            problems.append(f"{name} in the run folder differs from the store")
    if stored is not None:
        if verified_pinned is not None:
            if stored.get("pinned_bundle") is not None and stored.get("pinned_bundle") != verified_pinned:
                problems.append("the store's pinned_bundle differs from the verified bundle")
        else:
            try:
                noted = json.loads((Path(run_folder) / "bundle.json").read_bytes())
            except (OSError, ValueError, RecursionError):
                noted = {}
            noted = noted if isinstance(noted, dict) else {}
            # A store column left empty means the store did not record the bundle,
            # which provrun allows; a recorded value must match bundle.json.
            for key, col in (("uri", "bundle_uri"), ("pinned", "pinned_bundle")):
                if stored.get(col) is not None and noted.get(key) != stored.get(col):
                    problems.append(f"the store's {col} differs from bundle.json")
    return problems


def _verify_folder(
    run_folder: Path,
    *,
    catalog: Catalog | Callable[[], Catalog] | None,
    pinned: str | None,
    require_bundle: bool,
    store: EvidenceStore | None,
    verified_pinned: str | None = None,
) -> RunCheck:
    """Run all evidence, store, output, bundle and experiment checks on one run folder."""
    check = RunCheck(run_folder.name)
    check.problems = verify(run_folder / "evidence", run_id=run_folder.name)
    if store is not None and not check.problems:
        if store.storage_uri() != "file":
            check.problems = verify_store_copy(run_folder, store, verified_pinned=verified_pinned)
    if check.problems:
        return check
    check.problems = verify_outputs(run_folder)
    if verified_pinned is None:
        try:
            pinned = bundle_pin(run_folder, pinned)
        except EvidenceError as e:
            check.problems.append(str(e))
            return check
    check.problems += verify_bundle(run_folder, pinned, catalog, require=require_bundle)
    check.pinned = pinned
    check.problems += verify_experiment(run_folder, catalog)
    created = read_events(run_folder / "evidence")[0].data
    check.experiment = created.get("experiment_pin") if isinstance(created.get("experiment_pin"), str) else None
    return check


def verify_run(
    run_folder: Path,  # The run folder; its name is the run ID
    *,
    catalog: Catalog | Callable[[], Catalog] | None = None,  # Catalog or opener; reused once it opens
    bundle: str | None = None,  # Pinned bundle URI from outside the run folder; `None` uses bundle.json
    require_bundle: bool = False,  # Give a problem when there is no bundle to compare with
    store: EvidenceStore | None = None,  # Store the run used; non-FileStore copies are checked too
) -> RunCheck:  # The run ID, the problems found, and the bundle and experiment checked
    """Check a run as ``prove verify`` does.

    It checks the evidence, then the outputs, then the committed bundle, then the version of the experiment
    that the run names, read at its pin, whose hash must match the run's. With a store that keeps its own
    record, such as a SqliteStore, the run as the store holds it is checked too, and must match the folder.
    When ``run_folder`` does not exist locally and a pinned bundle URI is available (via ``bundle``
    or ``store``), the bundle is fetched through ``catalog.fs()`` into a temporary directory. It is
    then verified directly from the catalog without needing local ``--runs-root``. A malformed run
    gives problems, never an exception."""
    run_folder = Path(run_folder)
    if callable(catalog):
        catalog = _once(catalog)
    if not (run_folder / "evidence").is_dir():
        pinned = bundle
        from .store import QueryableEvidenceStore

        if pinned is None and isinstance(store, QueryableEvidenceStore):
            try:
                stored = store.run(run_folder.name)
            except ProveviError as e:
                return RunCheck(run_folder.name, problems=[f"cannot read run {run_folder.name} from store: {e}"])
            if isinstance(stored, dict) and isinstance(stored.get("pinned_bundle"), str):
                pinned = stored["pinned_bundle"]
        if pinned and catalog is not None:
            from provcat import ProvcatError, parse

            try:
                uri = parse(pinned)
            except ProvcatError as e:
                return RunCheck(run_folder.name, problems=[f"the bundle {pinned} is not a catalog URI: {e}"])
            if uri.selector is None:
                return RunCheck(
                    run_folder.name,
                    problems=[f"the bundle {pinned} is not pinned; give the URI with ?at= from the commit"],
                )
            try:
                cat = catalog() if callable(catalog) else catalog
                with tempfile.TemporaryDirectory(prefix="provevi-verify-") as tmp:
                    fetched = Path(tmp) / run_folder.name
                    cat.fs(register=False).get(pinned, fetched, recursive=True)
                    return _verify_folder(
                        fetched,
                        catalog=cat,
                        pinned=pinned,
                        require_bundle=require_bundle,
                        store=store,
                        verified_pinned=pinned,
                    )
            except Exception as e:
                return RunCheck(
                    run_folder.name,
                    problems=[f"cannot read the committed bundle {pinned}: {e}"],
                    pinned=pinned,
                )
    return _verify_folder(
        run_folder,
        catalog=catalog,
        pinned=bundle,
        require_bundle=require_bundle,
        store=store,
    )


def _once(open_catalog: Callable[[], Catalog]) -> Callable[[], Catalog]:
    """open_catalog, called at most once, so the bundle and the experiment
    share one catalog."""
    opened: list = []

    def get() -> Catalog:
        """Open the catalog on the first call and reuse it after."""
        if not opened:
            opened.append(open_catalog())
        return opened[0]

    return get


def verify_experiment(
    run_folder: Path,  # The run folder, whose run_created event names the experiment
    catalog: Catalog | Callable[[], Catalog] | None,  # Catalog or opener to read the experiment through
) -> list[str]:  # The problems found; empty when the experiment matches, or the run names none
    """Check the experiment that a run names in run_created.

    Its pin must read through the catalog, and the file there must have the hash that the run recorded."""
    from .experiments import experiment_problems

    created = read_events(Path(run_folder) / "evidence")[0].data
    if not any(k in created for k in ("experiment", "experiment_pin", "experiment_sha256")):
        if any(created.get(k) is not None for k in ("experiment_project", "experiment_app", "experiment_type")):
            return ["the run records experiment_project, experiment_app or experiment_type without an experiment"]
        return []
    if catalog is None:
        return [f"no catalog was given to read the experiment {created.get('experiment_pin')}"]
    try:
        if callable(catalog):
            catalog = catalog()
    except Exception as e:  # provcat's errors, and a bad configuration
        return [f"cannot open the catalog to read the experiment {created.get('experiment_pin')}: {e}"]
    return experiment_problems(catalog, created)
