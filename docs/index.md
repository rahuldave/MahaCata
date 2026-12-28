---
title: MahaCata
---

MahaCata runs AI agents on your data, and keeps a record of each run that you can check later.

An agent's answer is only as good as what you know about how it got it. You need to know which data it read, and which version of that data. You also need the prompt, the model and each tool that it called. The data changes after the run, and so do the prompt and the model. So a month later, nobody can say for sure what the agent saw.

MahaCata answers that in three ways. First, code names its data by a name that stays the same when the data moves, and MahaCata pins the version that each run reads. Second, it runs the agent in a folder of its own, where the inputs are read-only. Third, it records each step of the run as an event, and each event holds the hash of the one before it. A later change to the record breaks that chain, so a check finds it.

When the run file names a store for runs, MahaCata commits the record and the agent's answers there together, under the name of the run. A reviewer can then ask which runs read a file, and which version each one saw. They can also check that no one has changed an answer or the record since.

MahaCata is five Python packages that work together.

- **provcat** resolves catalog URIs. A catalog URI names a dataset, a model, a prompt, an MCP service, a container image (`image://`) or some code in words that stay the same when the storage changes. provcat turns it into the URI of a store, such as S3, lakeFS, GitHub or Hugging Face, or into a pinned version. It reads the object, or fetches it into a local cache (or node-level `NodeBlobCache`) and returns the path. Rooted `file` stores commit locally in `.provcat/`. It writes to every store except GitHub and Hugging Face, commits in rooted `file`, lakeFS and versioned buckets, branches in lakeFS and in any bucket, and merges in lakeFS. It runs `admit` hooks on writes (including `image_basic_gate`), manages tenant `registries:` config and makes read-only snapshots of pinned versions.
- **provrun** runs agents, workflows and model calls on data that provcat resolves. It asks a broker for each input and stages provcat's read-only snapshots into uniform mounts. It runs the agent in-process or isolated (`bwrap`, `sandbox-exec` or hardened Docker), resolves cataloged `image://` images host-side through `ImageResolver` and `provr images`, brokers MCP tools and `provcat-ro` demand paging, and records hashed evidence events.
- **provevi** stores, reads and checks the evidence of runs. Its command is `prove`. Its SQLite store (Schema v10) answers questions across runs, projects, apps, profiles, images (`runs_of_image()`), sessions, surfaces and executions (`runs_of_execution()`). It runs evaluations and pairwise Elo rankings, applies a telemetry policy, serves live feeds, verifies local folders or catalog bundles, and copies runs to MLflow. [What provevi does](provevi-features.md) shows it with examples, and [its tour](provevi-tour.md) runs them. [The design](provevi-design.md) and [the plan](provevi-plan.md) say what comes next.
- **provui** is the unified control-plane API and React web UI. Its command is `provu`. It authenticates users, enforces broker permissions, manages catalog nouns (including the `/images` registry), runs isolated jobs and Docker `code+pkg://` evaluation sweeps, streams live Server-Sent Events and serves the Evidence Workspace and Eval Workbench. Read [provui](provui.md).
- **provclient** is the thin `httpx`-only Python SDK (`PlatformClient` and `AsyncPlatformClient`) that lets external web applications and CLI tools call `provui` without importing internal MahaCata packages. Read [External app integration](app-integration.md).

provrun depends on provevi and provcat, provevi depends on provcat, and provui depends on provcat, provevi and provrun. provcat and provclient depend on none of the other MahaCata packages. [What MahaCata does](overview.md) follows one file through the core pipeline.

## Start here

| To do this | Read |
|---|---|
| Learn the three core packages together, by running an agent on a report and checking what it did | [The tutorial](tutorial.md) |
| Look up every logical URI scheme, segment rule, store driver and selector | [Nouns and URIs](nouns-and-uris.md) |
| Register, govern and run cataloged container images (`image://`, `provr images`, `/images`, Docker sweeps) | [Cataloged container images](images.md) |
| Learn provcat alone, step by step | [The provcat tutorial](provcat-tutorial.md) |
| Learn provrun alone, step by step | [The provrun tutorial](provrun-tutorial.md) |
| Learn provevi alone, step by step | [The provevi tutorial](provevi-tutorial.md) |
| See how the packages work together, with one example from each | [What MahaCata does](overview.md) |
| Run the web control plane and Eval Workbench (`provu`) | [provui](provui.md) |
| Connect an external web app or CLI through `provclient` | [External app integration](app-integration.md) |
| Walk through an end-to-end financial analysis evaluation and sweep | [Financial analysis tutorial](financial-analysis-tutorial.md) and [walkthrough](financial-analysis-walkthrough.md) |
| Run isolated `code+pkg://` workers (`bwrap` and Docker), `BrokerGateway` MCP and `provcat-ro` demand paging | [Sandbox and MCP tour](sandbox-mcp-tour.md) |
| Walk through the Benefits Navigator staging app and its v1-to-v2 migration | [Benefits Navigator tour](benefits-navigator-tour.md) and [migration tour](benefits-migration-tour.md) |
| See what provcat does, with examples | [What provcat does](provcat-features.md) |
| Run provcat on your own machine, step by step | [A runnable tour of provcat](tour.md) |
| See what provrun does, with examples | [What provrun does](provrun-features.md) |
| Run provrun on your own machine, from one file in a store to the evidence of its runs | [A runnable tour of provrun](provrun-tour.md) |
| Look up provrun's run file, library, telemetry policy and limits | [provrun](provrun.md) |
| See what provevi does with the evidence of runs, with examples | [What provevi does](provevi-features.md) |
| Run provevi on your own machine, step by step | [A runnable tour of provevi](provevi-tour.md) |
| Install lakeFS, etcd and the tools that the tests need, and run the tests | [Setup](setup.md) |
| Learn how the parts of provcat fit together | [Design](design.md) |
| Learn what a write and a commit guarantee | [Transactions](transactions.md) |
| Set up one lakeFS that keeps orgs apart | [A reference lakeFS target](lakefs-target.md) |
| Read why provrun is built as it is | [The provrun plan](provrun-plan.md) |
| Read how the evidence store will be built | [The provevi design](provevi-design.md) and [plan](provevi-plan.md) |
| Look up a class or a function | [Reference](api/index.md) |
| Look up the `provc` commands, URI forms, stores and configuration | [The provcat reference](reference.md) |
| Look up the `prove` commands, the stores, the tables and the policy's keys | [The provevi reference](provevi.md) |

## Install

You need Python 3.13 and [uv](https://docs.astral.sh/uv/). The workspace packages are not on PyPI, so clone the repository:

```
git clone https://github.com/rahuldave/MahaCata
cd MahaCata
uv sync
uv run provc --help
uv run provr --help
uv run prove --help
uv run provu --help
```

## This site

smalldocs builds this site from the folder `docs`.

```
uv run --group docs smalldocs preview docs
```
