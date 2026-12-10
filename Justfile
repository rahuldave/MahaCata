# MahaCata: every task is a recipe here. `just` lists them.
# Started by jnterfaces. A recipe below overrides a recipe of just install with the same name.
# just install adds the recipes of each tool: just install lint adds a tool, and just uninstall lint takes it out.
import? '.agents/install.just'

# One run ID for this just call and each just call inside it, for the run log of jlog. Keep it in this file only
export JLOG_RUN := env("JLOG_RUN", uuid())

# Each word after a recipe's name reaches its commands whole, as "$1", "$2" and so on; "$@" is all of them
set positional-arguments

# A recipe of this file with the name of a recipe of just install, such as lint, takes its place. A step of just
# check, such as lint, ends with the line: jlog step lint
set allow-duplicate-recipes

# Package sub-Justfiles for workspace members
mod provcat 'packages/provcat/Justfile'
mod provclient 'packages/provclient/Justfile'
mod provrun 'packages/provrun/Justfile'
mod provevi 'packages/provevi/Justfile'
mod provui 'packages/provui/Justfile'

[private]
default:
    @just --list --unsorted --list-submodules

# Preview the documentation site locally with smalldocs
docs:
    uv run --group docs smalldocs preview docs

# Build the documentation site strictly into docs/_site
docs-build:
    uv run --group docs smalldocs render docs --strict

# Check the documentation site in the workspace environment so local packages import cleanly
docs-check:
    uv run --group docs smalldocs render docs --strict
    uv run --group docs smalldocs check docs
    jlog step docs-check

# Run the overall tutorial; pass --online to call a real model (needs ANTHROPIC_API_KEY)
tutorial *args:
    bash tours/tutorial/run.sh "$@"
