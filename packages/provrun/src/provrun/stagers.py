"""Stagers: make granted snapshots visible to the agent.

``LocalBindStager`` copies each granted input and skill snapshot into the run
folder, with a copy-on-write clone where the disk has one, and keeps every file
and mount folder read-only. A clone shares no inode with the snapshot, so
nothing a run does to its inputs reaches the snapshot that other runs use.
It exposes ``mount_specs`` for Docker bind mounts, and ``verify_inputs`` checks
the SHA-256 digests of both staged inputs and staged skills after the run.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from provcat.cache import copy_readonly, find_twins, tree_digest

from .errors import ProvrunError
from .spec import RunSpec, StagedInput

if TYPE_CHECKING:
    from .context import RunContext
    from .resolve import Snapshot

__all__ = ["InputCheckError", "LocalBindStager", "Stager"]


class InputCheckError(ProvrunError):
    """A staged input or skill changed during the run."""


_RESERVED_INPUT_NAMES: frozenset[str] = frozenset({"_request.json", "_paged"})


def _validate_stage_names(items: Sequence[tuple[str, Snapshot]], label: str) -> None:
    """Reject empty, repeated, reserved, control-char, multi-segment or case-colliding names before staging."""
    names = [name for name, _ in items]
    for name in names:
        if (
            names.count(name) > 1
            or "/" in name
            or "\\" in name
            or name in ("", ".", "..")
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in name)
        ):
            raise ValueError(f"{label} name {name!r} is empty, repeated or not a single name")
        if label == "input" and name.casefold() in _RESERVED_INPUT_NAMES:
            raise ValueError(f"{label} name {name!r} is reserved")
    twins = find_twins((n,) for n in names)
    if twins is not None:
        raise ValueError(f"{label} names {twins[0]!r} and {twins[1]!r} collide under case/Unicode folding")


class Stager(ABC):
    """Makes the snapshots of a run visible to its agent, and checks them after the run."""

    @abstractmethod
    def stage(
        self,
        ctx: RunContext,  # The run; its recorder takes the evidence
        inputs: list[tuple[str, Snapshot]],  # Each input's name under /input, and its snapshot
    ) -> RunSpec:  # The staged inputs and the run's folders, as the backend gets them
        """Stage (name, snapshot) pairs for one run."""

    def stage_skills(
        self,
        ctx: RunContext,  # The run; its folder holds the skills folder, and its recorder takes input_staged
        run: RunSpec,  # The RunSpec to populate with skills and skills_dir
        skills: Sequence[tuple[str, Snapshot]],  # Each skill's name and verified snapshot
    ) -> list[StagedInput]:  # The staged skill entries mounted read-only under run.agent_skills
        """Stage granted skill snapshots onto run; defaults to read-only local bind staging."""
        return LocalBindStager().stage_skills(ctx, run, skills)

    def mount_specs(
        self,
        run: RunSpec,  # The RunSpec produced by stage
    ) -> tuple[tuple[Path, str, bool], ...]:  # Tuples of (host_path, container_path, read_only)
        """Return read-only and read-write bind-mount specifications for local or container runtimes."""
        mounts: list[tuple[Path, str, bool]] = [(run.input_dir, run.agent_input, True)]
        if run.skills_dir is not None:
            mounts.append((run.skills_dir, run.agent_skills, True))
        mounts.append((run.output_dir, run.agent_output, False))
        mounts.append((run.scratch_dir, run.agent_scratch, False))
        return tuple(mounts)

    def verify_inputs(
        self,
        ctx: RunContext,  # The run; its recorder takes one input_verified for each staged input or skill
        run: RunSpec,  # The run spec that stage returned
    ) -> None:  # Nothing
        """Hash each staged input and skill again, and write input_verified for each.

        Raises InputCheckError if any staged input or skill changed."""
        changed: list[str] = []
        for i in run.inputs:
            with ctx.recorder.step("input_verified", self.__class__.__name__, refs=[i.uri, i.pinned]) as step:
                now = tree_digest(i.host_path) if i.host_path.exists() else None
                step.data.update(name=i.name, sha256=i.digest, unchanged=now == i.digest)
                if now != i.digest:
                    changed.append(i.name)
        for s in run.skills:
            with ctx.recorder.step("input_verified", self.__class__.__name__, refs=[s.uri, s.pinned]) as step:
                now = tree_digest(s.host_path) if s.host_path.exists() else None
                step.data.update(name=s.name, sha256=s.digest, unchanged=now == s.digest, role="skill")
                if now != s.digest:
                    changed.append(f"skill:{s.name}")
        if changed:
            raise InputCheckError(f"inputs changed during the run: {changed}")


class LocalBindStager(Stager):
    """Copies granted input and skill snapshots read-only into bind-mountable run folders."""

    def _stage_into(
        self,
        ctx: RunContext,
        target_dir: Path,
        agent_root: str,
        items: Sequence[tuple[str, Snapshot]],
        *,
        label: str,
        role: str | None = None,
    ) -> list[StagedInput]:
        """Stage named snapshots into a read-only directory and record input_staged events."""
        _validate_stage_names(items, label)
        target_dir.mkdir(parents=True, exist_ok=True)
        staged: list[StagedInput] = []
        for name, snap in items:
            agent_path = f"{agent_root.rstrip('/')}/{name}"
            with ctx.recorder.step("input_staged", self.__class__.__name__, refs=[snap.uri, snap.pinned]) as step:
                dest = target_dir / name
                copy_readonly(snap.path, dest)
                staged_digest = tree_digest(dest)
                event_data: dict[str, object] = {
                    "name": name,
                    "sha256": staged_digest,
                    "kind": snap.kind,
                    "agent_path": agent_path,
                }
                if role is not None:
                    event_data["role"] = role
                step.data.update(**event_data)
                if staged_digest != snap.digest:
                    raise InputCheckError(
                        f"{label} {name}: staged copy SHA-256 {staged_digest} != snapshot {snap.digest}"
                    )
            staged.append(
                StagedInput(name, snap.uri, snap.pinned, snap.digest, snap.kind, target_dir / name, agent_path)
            )
        target_dir.chmod(0o555)
        return staged

    def stage(
        self,
        ctx: RunContext,  # The run; its folder holds the input and skills folders, and its recorder takes input_staged
        inputs: list[tuple[str, Snapshot]],  # Each input's name, one part of a path and not repeated, and its snapshot
        *,
        skills: Sequence[tuple[str, Snapshot]] = (),  # Optional named skill snapshots to stage read-only under /skills
    ) -> RunSpec:  # The staged inputs, optional staged skills, and the run's output and scratch folders
        """Copy input and optional skill snapshots read-only, check SHA-256 digests, and freeze mount directories."""
        input_dir = ctx.folder / "input"
        staged = self._stage_into(ctx, input_dir, "/input", inputs, label="input")
        run = RunSpec(ctx.run_id, staged, input_dir, ctx.folder / "output", ctx.folder / "scratch")
        if skills:
            self.stage_skills(ctx, run, skills)
        return run

    def stage_skills(
        self,
        ctx: RunContext,  # The run; its folder holds the skills folder, and its recorder takes input_staged
        run: RunSpec,  # The RunSpec to populate with skills and skills_dir
        skills: Sequence[tuple[str, Snapshot]],  # Each skill's name and verified snapshot
    ) -> list[StagedInput]:  # The staged skill entries mounted read-only under run.agent_skills
        """Copy granted skill snapshots to <run folder>/skills/<name>, check SHA-256 digests, and freeze the folder."""
        if not skills:
            return []
        if run.skills_dir is not None:
            raise ValueError("skills have already been staged for this run")
        skills_dir = ctx.folder / "skills"
        staged = self._stage_into(ctx, skills_dir, run.agent_skills, skills, label="skill", role="skill")
        run.skills = staged
        run.skills_dir = skills_dir
        return staged
