---
title: Notes on installing jnterfaces in a Python monorepo
---

This note records what happened when we installed `jnterfaces` (`v0.5.2`) in MahaCata. MahaCata is a `uv` workspace with three Python packages (`packages/provcat`, `packages/provrun` and `packages/provevi`) and a planned mixed Python and TypeScript package (`packages/provui`). Most of `jnterfaces` assumes a single package at the repository root. We kept one root install, added thin sub-Justfiles for each package and documented nine upstream changes that `jnterfaces` needs for monorepos and legacy migrations.

## Terms

| Term | Meaning |
|---|---|
| uv workspace | One Git repository with one `uv.lock`, a root `pyproject.toml` (`package = false`) and member packages under `packages/*`. |
| member | One package directory inside the workspace, such as `packages/provcat` or `packages/provui`. |
| root install | A single `jnterfaces` installation at the Git root that owns `.agents/`, `.pre-commit-config.yaml`, `Justfile`, `jlog` and the commit gate. |
| sub-Justfile | A small `Justfile` inside a member folder, mounted from the root `Justfile` with a Just `mod` statement. |

## Root install results

We ran the root install with `--profile python` and the answers `issues=top`, `integration=verify`, `tasker=git` and `review-model=strongest`.

- **Manifest merge.** The installer added `default-groups = "all"` under `[tool.uv]` and `pythonpath = ["."]` inside the existing `[tool.pytest.ini_options]` table in `pyproject.toml`. It did not duplicate table headers.
- **Agent instructions.** After we migrated `CLAUDE.md` to `AGENTS.md` with a `CLAUDE.md -> AGENTS.md` symlink, the installer prepended the `tasker.md` and `prose.md` lines to `AGENTS.md` and kept the symlink intact.
- **Core checks.** The checks that passed and logged steps to `.agents/log` were `just tools-check` (8 of 8 programs), `just install --check`, `just prose-check`, `just diff-check` and `just test -m unit` (408 tests with coverage XML).

## Problems with per-package installs

Running `install_stack.py --target packages/<member>` inside each package breaks two assumptions of the stack:

1. **Repo-level files duplicate into subfolders.** The `tasker` and `prose` roles install over 140 skill files, `.claude/settings.json`, `.codex/hooks.json`, `.pre-commit-config.yaml` and `.github/workflows/*.yml`. GitHub ignores workflows inside `packages/<member>/.github/workflows/`, and pre-commit hooks run only from the Git root.
2. **The commit gate requires one root log.** `jlog pass` and `commit_gate.py` evaluate the whole Git worktree from a single root `.agents/log` directory.

## Layout adopted in MahaCata

We used a two-layer layout to keep one commit gate and give each package its own entry points.

### Root Justfile

The root `Justfile` keeps the single `jnterfaces` install (`import? '.agents/install.just'`), mounts each member as a Just module and overrides the docs recipes:

```just
mod provcat 'packages/provcat/Justfile'
mod provrun 'packages/provrun/Justfile'
mod provevi 'packages/provevi/Justfile'
```

We uninstalled the `docs` role (`just uninstall docs`) because its recipe clashed with a custom `docs-check` and ran `smalldocs` outside the workspace virtual environment. In its place, the root `Justfile` defines `docs`, `docs-build` and `docs-check` through `uv run --group docs smalldocs` and ends `docs-check` with `jlog step docs-check`. After a second `just install`, both `just install --check` and `just docs-check` passed (`83 page(s); 0 thing(s) to look at`).

### Per-package sub-Justfiles

Each member (`packages/provcat/Justfile`, `packages/provrun/Justfile` and `packages/provevi/Justfile`) defines only package-scoped recipes (`fmt`, `fmt-check`, `lint`, `test`, `tour`, `tutorial`, plus `unit` and `integration` in `provcat`).

Each sub-Justfile computes paths from `source_directory()` and passes `--project` to `uv run`:

```just
root := source_directory() / "../.."
pkg := source_directory()

test *args:
    uv run --project {{quote(root)}} pytest {{quote(pkg / "tests")}} "$@"
```

Because `source_directory()` always points to the sub-Justfile's folder, `just provcat unit` from the root and `just unit` from `packages/provcat` run the same command.

### Planned pattern for a mixed Python and TypeScript member

When we add a React and Vite frontend beside the FastAPI backend in `packages/provui`, its `package.json` and `tsconfig.json` will live inside `packages/provui` rather than at the root. Until `jnprofile-typescript` accepts a subdirectory, `packages/provui/Justfile` will define the TypeScript recipes (`ts-fmt-check`, `ts-lint`, `ts-typecheck`, `ts-test`, `ts-build`). Step overrides in the root `Justfile` will call them before `jlog step <name>`.

## Changes needed upstream in jnterfaces

During this migration, we found nine gaps in `jnterfaces` and its profile packages, plus one minor guard mismatch. Fixing them will let future monorepos and existing repositories use `just install` without hand-written overrides.

### 1. Run `smalldocs` in the workspace environment when local API packages exist

When the `docs` role was installed, `.agents/skills/docs/docs.just` ran `uvx --quiet smalldocs@0.5.13 check docs`. The isolated `uvx` environment cannot import workspace packages named under `api.packages` in `docs/_smalldocs.yml`, so `just docs-check` failed with `No module named 'provcat'`.

**Proposed change.** When `pyproject.toml` defines a `docs` dependency group or `[tool.uv.workspace]`, let `docs.just` run `uv run --group docs smalldocs` instead of `uvx`. Alternatively, expose a setup answer such as `docs-runner=uv-group|uvx`.

### 2. Declare workspace members in `.agents/stack.json`

`stack.json` currently assumes that every profile lives at the root. A monorepo needs repo-level roles (`tasker`, `prose`, `docs`, hooks and CI) there, paired with per-member profiles:

```json
{
  "members": {
    "packages/provcat": {"profiles": ["python"]},
    "packages/provrun": {"profiles": ["python"]},
    "packages/provevi": {"profiles": ["python"]},
    "packages/provui": {"profiles": ["python", "typescript"]}
  }
}
```

**Proposed change.** Update `install_stack.py` to generate a thin Just module for each member under `.agents/just/`, or to link member Justfiles. Have the root `just check` run across all members and record one root `jlog pass`.

### 3. Add subdirectory support to profile packages

`jnprofile-typescript` detects `package.json` and `tsconfig.json` only at the repository root, and `jnprofile-python` runs `ruff`, `pytest`, `interrogate` and `api-check` across the whole tree.

**Proposed change.** Let each profile accept a member path (`subdir`). Each tool (`npm`, `tsc`, `eslint`, `ruff`, `pytest` and `coverage-check`) can then scope its commands and coverage XML paths to that member.

### 4. Let legacy monorepos opt in to strict tools per member

When we ran `just check` on this repository, it reported pre-existing issues across all three packages:

- `just lint` reported 176 pre-existing Ruff errors (mostly `E501` lines over 120 characters), and `just fmt-check` flagged formatting in existing Python files and Python code fences in Markdown.
- `just docstring-check` flagged private helpers and utility scripts with no docstrings.
- `just api-check` reported 426 of 892 functions, methods and classes typed and documented, because MahaCata previously checked only its public API and not private `_` helpers.

**Proposed change.** Let a repository opt in to strict tools (`docstring`, `api`, `typecheck`) per member, or use a baseline mode that checks only changed files. New packages (`packages/provui`) can then enforce every check from the first commit while legacy packages catch up incrementally.

### 5. Handle multi-package versions in `version`, `release-check` and `release.yml`

The `version` recipe in `jnprofile-python` reads only the root `pyproject.toml` (`version = "0.1.0"`). In a `uv` workspace (`package = false`), member packages under `packages/*/pyproject.toml` can have their own versions (`provcat` is `0.2.0`, while `provrun` and `provevi` are `0.1.0`). The starter `.github/workflows/release.yml` also runs `just check` on `main` without repo-specific system dependencies (such as `ripgrep`), and runs `just release` to tag and bump only the root manifest.

**Proposed change.** Update `release-check` and `release.yml` to support workspace mode. Let the workspace either enforce one shared version across the root and members, or disable single-tag release automation when members version independently.

### 6. Match member test folders in `TESTS`

`jnprofile-python` defines `TESTS = ('tests/**', '**/test_*.py', '**/*_test.py', '**/conftest.py')` in `steps.py`. The first pattern matches only a `tests/` folder at the repository root. In a monorepo, shared test helpers inside member test folders (such as `packages/provcat/tests/object_store_suite.py`) do not match `**/test_*.py`, so `docstring-check` and `coverage-check` treat them as production code.

**Proposed change.** Change `'tests/**'` to `'**/tests/**'` in `profile.json` and `steps.py`.

### 7. Resolve the bootstrap deadlock for `.agents/coverage-exclude.txt` on existing repos

`coverage-check` reads `.agents/coverage-exclude.txt` from the parent commit (`HEAD`) so a commit cannot exempt its own new code. When an existing repository adopts `jnterfaces`, `HEAD` has no `.agents/coverage-exclude.txt` yet. Meanwhile `fmt-check`, `lint` and `docstring-check` check every `.py` file in the repository, such as standalone shell-tour scripts (`tours/**`) and setup scripts (`packages/provcat/scripts/**`). If you edit those scripts to pass formatting and docstrings, `coverage-check` fails because no pytest test imports them. Adding those paths to `.agents/coverage-exclude.txt` in the same commit does not help, because `coverage-check` ignores the new exclude file until the next commit.

**Proposed change.** Let `install_stack.py` offer a pre-gate bootstrap commit for `.agents/coverage-exclude.txt` and `.agents/generated.txt` before it installs the pre-commit hooks. Alternatively, on the first commit that introduces `.agents/stack.json`, let `coverage-check` read `.agents/coverage-exclude.txt` from the commit itself (subject to human PR review).

### 8. Keep `smalldocs` docments safe under `ruff format`

`smalldocs` reads `# docment` comments only when they stay on the same line as the parameter or return annotation. When `ruff format` wraps a long parameter line (`line-length = 120`), it moves the comment onto a line that `smalldocs` does not read. The dropped comment then breaks `api-check` and `docs-check`.

**Proposed change.** Document this interaction in the Python profile skill, or teach `smalldocs` to attach docments across wrapped annotations.

### 9. Mark local-only agent tools `each_clone` so `release.yml` passes `tools-check` in CI

`.github/workflows/release.yml` runs `just check`, which starts with `tools-check`. In `.agents/stack.json`, `gest` and `jagt` omit `"each_clone": true`, so `.agents/tools_check.py` requires them in CI even though `release.yml` installs only `just`, `uv` and `jlog`. Every push to `main` would fail on `tools-check` before tests run.

**Proposed change.** Mark `gest` and `jagt` as `"each_clone": true` in `agent_gest_git_skills`, or install them in `release.yml` if CI needs them.

### The `skip_if` guard in `jnprofile-python/profile.json`

The `skip_if` guard for `files/pytest.toml` checks for `"[tool.pytest]"` in `pyproject.toml`, while standard `pyproject.toml` files use `[tool.pytest.ini_options]`. Part merging still added `pythonpath = ["."]` into the existing table without error. Changing the guard to `"[tool.pytest.ini_options]"` would align it with the table that `files/pytest.toml` writes.
