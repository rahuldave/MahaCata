"""Stagers: make granted snapshots visible to the agent.

``LocalBindStager`` copies each granted input and skill snapshot into the run
folder, with a copy-on-write clone where the disk has one, and keeps every file
and mount folder read-only. A clone shares no inode with the snapshot, so
nothing a run does to its inputs reaches the snapshot that other runs use.
It exposes ``mount_specs`` for Docker bind mounts, and ``verify_inputs`` checks
the SHA-256 digests of both staged inputs and staged skills after the run.
"""

from __future__ import annotations

import os
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provcat.cache import find_twins, tree_digest
from provcat.node_cache import project_readonly, project_writable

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

    def stage_context_packs(
        self,
        ctx: RunContext,  # The run; its folder holds context_packs, and its recorder takes input_staged
        run: RunSpec,  # The RunSpec to populate with context_packs and context_packs_dir
        packs: Sequence[tuple[str, Snapshot]],  # Each pack's name and verified snapshot
    ) -> list[StagedInput]:  # The staged pack entries mounted read-only under run.agent_context_packs
        """Stage granted context pack snapshots onto run; defaults to read-only local bind staging."""
        return LocalBindStager().stage_context_packs(ctx, run, packs)

    def prepare_paged_dir(
        self,
        ctx: RunContext,  # The run; its folder holds the sibling paged/ directory
        run: RunSpec,  # The RunSpec to populate with paged_dir
    ) -> Path:  # Host path mounted read-only at run.agent_paged (/paged)
        """Prepare a separate sibling directory for demand-paged artifacts outside /input."""
        return LocalBindStager().prepare_paged_dir(ctx, run)

    def stage_workspace(
        self,
        ctx: RunContext,  # The run; its folder holds the mutable workspace/ directory
        run: RunSpec,  # The RunSpec to populate with workspace_dir
        source: Path | None = None,  # Optional source directory CoW-cloned writable into workspace
    ) -> Path:  # Host path mounted read-write at run.agent_workspace (/workspace)
        """Prepare a writable workspace directory separate from /output so symlinks never enter /output."""
        return LocalBindStager().stage_workspace(ctx, run, source=source)

    def stage_tools_bin(
        self,
        ctx: RunContext,  # The run; its folder holds the read-only tools_bin/ directory
        run: RunSpec,  # The RunSpec to populate with tools_bin_dir
        *,
        python_executable: str | None = None,  # Optional Python interpreter path for the mcp-call shebang
    ) -> Path:  # Host path mounted read-only at run.agent_tools_bin (/tools/bin)
        """Materialize read-only CLI helpers (``mcp-call``) for mounting at ``/tools/bin``."""
        return LocalBindStager().stage_tools_bin(ctx, run, python_executable=python_executable)

    def stage_tools_root(
        self,
        ctx: RunContext,  # The run; its folder holds the read-only tools/ directory
        run: RunSpec,  # The RunSpec to populate with tools_dir
        *,
        tool_index: Mapping[str, Any] | None = None,  # Optional policy-filtered /tools/index.json mapping
        python_executable: str | None = None,  # Optional Python interpreter path for helper script shebangs
    ) -> tuple[Path, dict[str, Any]]:  # (Host path mounted at /tools, tools_manifest summary dict)
        """Materialize the full read-only ``/tools`` tree (index, bin helpers, wrappers, and Python SDK)."""
        return LocalBindStager().stage_tools_root(ctx, run, tool_index=tool_index, python_executable=python_executable)

    def mount_specs(
        self,
        run: RunSpec,  # The RunSpec produced by stage
    ) -> tuple[tuple[Path, str, bool], ...]:  # Tuples of (host_path, container_path, read_only)
        """Return read-only and read-write bind-mount specifications for local or container runtimes."""
        mounts: list[tuple[Path, str, bool]] = [(run.input_dir, run.agent_input, True)]
        if run.paged_dir is not None:
            mounts.append((run.paged_dir, run.agent_paged, True))
        if run.skills_dir is not None:
            mounts.append((run.skills_dir, run.agent_skills, True))
        if run.context_packs_dir is not None:
            mounts.append((run.context_packs_dir, run.agent_context_packs, True))
        if run.tools_dir is not None:
            mounts.append((run.tools_dir, run.agent_tools_dir, True))
        elif run.tools_bin_dir is not None:
            mounts.append((run.tools_bin_dir, run.agent_tools_bin, True))
        if run.workspace_dir is not None:
            mounts.append((run.workspace_dir, run.agent_workspace, False))
        mounts.append((run.output_dir, run.agent_output, False))
        mounts.append((run.scratch_dir, run.agent_scratch, False))
        return tuple(mounts)

    def verify_inputs(
        self,
        ctx: RunContext,  # The run; its recorder takes one input_verified for each staged input, skill or pack
        run: RunSpec,  # The run spec that stage returned
    ) -> None:  # Nothing
        """Hash each staged input, skill, and context pack again, and write input_verified for each.

        Raises InputCheckError if any staged input, skill, or context pack changed."""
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
        for p in run.context_packs:
            with ctx.recorder.step("input_verified", self.__class__.__name__, refs=[p.uri, p.pinned]) as step:
                now = tree_digest(p.host_path) if p.host_path.exists() else None
                step.data.update(name=p.name, sha256=p.digest, unchanged=now == p.digest, role="context_pack")
                if now != p.digest:
                    changed.append(f"context_pack:{p.name}")
        if changed:
            raise InputCheckError(f"inputs changed during the run: {changed}")


class LocalBindStager(Stager):
    """Stages read-only input, skill, context-pack, paged and tools_bin mounts plus writable workspace folders."""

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
                staged_digest = project_readonly(snap.path, dest)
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
        ctx: RunContext,  # The run; its folder holds the staged mount folders, and its recorder takes input_staged
        inputs: list[tuple[str, Snapshot]],  # Each input's name, one part of a path and not repeated, and its snapshot
        *,
        skills: Sequence[tuple[str, Snapshot]] = (),  # Optional named skill snapshots to stage read-only under /skills
        context_packs: Sequence[tuple[str, Snapshot]] = (),  # Optional context packs staged under /context/packs
        paged: bool = False,  # When True, prepare a separate sibling /paged directory outside /input
        workspace_source: Path | None = None,  # Optional source directory CoW-cloned writable into /workspace
    ) -> RunSpec:  # The staged inputs, optional mounts, and the run's output and scratch folders
        """Copy snapshots read-only without hardlinks, verify SHA-256 digests, and prepare optional run mounts."""
        input_dir = ctx.folder / "input"
        staged = self._stage_into(ctx, input_dir, "/input", inputs, label="input")
        run = RunSpec(ctx.run_id, staged, input_dir, ctx.folder / "output", ctx.folder / "scratch")
        if skills:
            self.stage_skills(ctx, run, skills)
        if context_packs:
            self.stage_context_packs(ctx, run, context_packs)
        if paged:
            self.prepare_paged_dir(ctx, run)
        if workspace_source is not None:
            self.stage_workspace(ctx, run, source=workspace_source)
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

    def stage_context_packs(
        self,
        ctx: RunContext,  # The run; its folder holds context_packs, and its recorder takes input_staged
        run: RunSpec,  # The RunSpec to populate with context_packs and context_packs_dir
        packs: Sequence[tuple[str, Snapshot]],  # Each pack's name and verified snapshot
    ) -> list[StagedInput]:  # The staged context pack entries mounted read-only under /context/packs
        """Copy context pack snapshots into <run folder>/context_packs/<name>, verify SHA-256, and freeze."""
        if not packs:
            return []
        if run.context_packs_dir is not None:
            raise ValueError("context packs have already been staged for this run")
        packs_dir = ctx.folder / "context_packs"
        staged = self._stage_into(
            ctx, packs_dir, run.agent_context_packs, packs, label="context_pack", role="context_pack"
        )
        run.context_packs = staged
        run.context_packs_dir = packs_dir
        return staged

    def prepare_paged_dir(
        self,
        ctx: RunContext,  # The run; its folder holds the sibling paged directory
        run: RunSpec,  # The RunSpec to populate with paged_dir
    ) -> Path:  # Host path mounted read-only inside sandboxes at /paged
        """Create a separate sibling directory for demand-paged artifacts so /input remains immutable."""
        paged_dir = ctx.folder / "paged"
        if paged_dir.is_symlink():
            raise ValueError(f"paged directory must not be a symlink: {paged_dir}")
        paged_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(paged_dir, 0o755)
        run.paged_dir = paged_dir
        return paged_dir

    def stage_workspace(
        self,
        ctx: RunContext,  # The run; its folder holds the mutable workspace directory
        run: RunSpec,  # The RunSpec to populate with workspace_dir
        source: Path | None = None,  # Optional source directory CoW-cloned writable into workspace
    ) -> Path:  # Host path mounted read-write at /workspace
        """Create a mutable /workspace folder separate from /output, CoW-cloning optional source without hardlinks."""
        if run.workspace_dir is not None:
            raise ValueError("workspace has already been staged for this run")
        ws_dir = ctx.folder / "workspace"
        if ws_dir.is_symlink() or ws_dir.exists():
            raise ValueError(f"workspace directory already exists or is a symlink: {ws_dir}")
        if source is not None:
            src_path = Path(source)
            if src_path.is_symlink() or not src_path.is_dir():
                raise ValueError(f"workspace source {source} must be a plain directory")
            project_writable(src_path, ws_dir)
        else:
            ws_dir.mkdir(parents=True, exist_ok=True)
        run.workspace_dir = ws_dir
        return ws_dir

    def stage_tools_bin(
        self,
        ctx: RunContext,  # The run; its folder holds the read-only tools_bin directory
        run: RunSpec,  # The RunSpec to populate with tools_bin_dir
        *,
        python_executable: str | None = None,  # Optional Python interpreter path for the mcp-call shebang
    ) -> Path:  # Host path mounted read-only at /tools/bin
        """Write read-only ``mcp-call`` helper into ``<run folder>/tools_bin`` and freeze it."""
        from .mcp_cli import stage_tools_bin as _stage_tools_bin

        tools_dir = _stage_tools_bin(ctx.folder / "tools_bin", python_executable=python_executable)
        run.tools_bin_dir = tools_dir
        return tools_dir

    def stage_tools_root(
        self,
        ctx: RunContext,  # The run; its folder holds the read-only tools directory
        run: RunSpec,  # The RunSpec to populate with tools_dir
        *,
        tool_index: Mapping[str, Any] | None = None,  # Optional policy-filtered /tools/index.json mapping
        python_executable: str | None = None,  # Optional Python interpreter path for helper shebangs
    ) -> tuple[Path, dict[str, Any]]:  # (Host path mounted at /tools, tools_manifest summary dict)
        """Stage the full read-only ``/tools`` tree into ``<run folder>/tools`` and freeze it."""
        from .mcp_cli import stage_tools_root as _stage_tools_root

        tools_root, manifest_summary = _stage_tools_root(
            ctx.folder / "tools",
            tool_index=tool_index,
            python_executable=python_executable,
        )
        run.tools_dir = tools_root
        run.tools_bin_dir = tools_root / "bin"
        return tools_root, manifest_summary
