---
title: Reference
---

These pages come from the docstrings and the types of the code. Each build writes them again.

- **provcat** covers catalog URIs, the configuration, the resolver, and `Catalog` with its reads, writes and snapshots. It also covers the hooks, the fsspec file system, the stores and the cache.
- **provrun** covers the run entry for programs, the run context, the evidence, the broker, the resolver and the stager. It also covers `model://`, `agent://`, `prompt://` and `skill://` resolution, the unified `RunExecutor` classes (`SingleRunExecutor`, `DagRunExecutor`, `CodeJudge`, `RubricJudge`), the specs, the backends, offline cost accounting, cartesian sweeps with question DAGs and linting, the tools, the outputter and the runner. Last, it covers the control of library telemetry, where a run's spans go, and `provr`. `provrun.live` gives a run's live feed.
- **provevi** covers the event format, the stores and their writers, and the `sqlite` store and its queries. It also covers evaluation statistics (Cohen's kappa, confusion matrices and Elo ratings), the checks of a run and catalog-first bundle reading, the functions that find runs, the telemetry policy and the copy in MLflow. Last, it covers what a live viewer of a run sees, experiments and `app://` applications in the catalog, and `prove`.
- **provui** covers the identity types, the authentication provider, the helpers for password files, the permission broker, the `@require` API route guard and the server-side web URL guard for FastAPI. It covers the job queue, the out-of-process worker supervisor and the API routers for catalog, apps, experiments, jobs, runs, SSE, Evidence, evaluations and lineage. Last, it covers the tours catalog, the demo bootstrap, the FastAPI app factory and `provu`.

The sidebar lists one page for each public module. A page shows the names in the module's `__all__`. Each package exports the main ones from its top, as in `from provrun import run_file`. On a page, the docstring of a function or class says what it does, and the table gives each parameter and the return value with its type, default and description. Each description is the comment beside the parameter in the code.
