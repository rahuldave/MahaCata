---
title: provevi reference
---

This page lists provevi's commands, stores, tables, policy keys, exit codes and errors. [What provevi does](provevi-features.md) shows the features with examples, [the tour](provevi-tour.md) runs them, and [the design](provevi-design.md) explains how the parts fit together.

provevi stores, reads and checks the evidence of provrun's runs. Its command is `prove`. Phases 1 to 5 of [the plan](provevi-plan.md) are built.

Phase 1 gave the package, the `file` store and the checks. Phase 2 gave the `sqlite` store, which answers questions across runs. Phase 4 gave the copy in MLflow, for MLflow's viewer. Phase 5 gave experiments as catalog objects, and agent classes.

provevi's part of Phase 3 is built, and it reads and checks the telemetry policy. provrun applies steps 2 to 10 of the phase. They record the telemetry variables, own the providers, turn off each library's own telemetry, and find what cannot be turned off. Step 9 sends provrun's spans to approved destinations, by provevi's rule that matches a variable to a destination. For MLflow, provrun calls Phase 4's copy when a run is sealed.

The span receiver comes in Phase 6, and the `postgres` store in Phase 7. Neither is built.

## Terms

- **Run folder:** the folder of one run, under the runs root. It holds `evidence/`, `output/` and, when the run has one, `bundle.json`.
- **Evidence:** the file `events.jsonl`, the folder `payloads/` and the file `manifest.json`, in `evidence/`.
- **Store:** an object that keeps the evidence of runs. `FileStore` writes the files in each run folder, as provrun always has. `SqliteStore` also keeps every run in one SQLite file.
- **Store URI:** the name of a store. `file` is the file store, and `sqlite:///evidence.db` is a SQLite file.
- **Project:** a 4-segment cataloged agent suite, eval harness or workflow (`project://org/domain/env/project`) registered in provcat's `projects` configuration (YAML or etcd).
- **App (user-facing surface):** a 5-segment `app://org/domain/env/project/app_name` instantiation registered in provcat's `apps` configuration (YAML or etcd) under its owning project.
- **Experiment:** a 5-segment versioned folder in the catalog (`experiment://acme/risk/dev/credit/q`) holding `experiment.yaml`. Every experiment belongs to the 4-segment project matching its prefix (`project://acme/risk/dev/credit`), and may carry a freeform `type` tag for comparing runs. See [Nouns and URIs](nouns-and-uris.md).
- **Agent class:** an agent's name in the org, domain and environment of its runs, such as `acme/demo/dev/revenue-question`. The store finds it in the runs.
- **Agent version:** the SHA-256 of an agent's spec, without its `prompt` and its `inputs`, which are the task and not the agent.
- **Parent run:** the run that started a run, as a workflow starts its steps.
- **Writer:** what a store gives for one run. provrun's recorder hands it each event line and each payload, and seals it at the end.
- **Committed bundle:** a copy of the run's evidence that provrun commits through provcat, in another store.
- **Telemetry policy:** the operator's file that says what may record or send data from a run, besides the evidence.
- **Destination:** a place outside the evidence that spans may go to, such as Logfire or an OpenTelemetry endpoint.
- **Copy in MLflow:** a sealed run, rebuilt from its evidence in MLflow's tables, for MLflow's viewer. The evidence stays the record.

## How the packages depend on each other

provrun depends on provevi, and provevi depends on provcat. provevi never imports provrun.

provrun decides what each event means, and it builds the hash chain. provevi holds the event format, the stores and every check.

## Check a run from a program

Each check is a library function. It returns the problems it finds, and prints nothing. A malformed run folder, such as a `bundle.json` that is not JSON, also gives a problem, not an exception.

```python
from provevi import find_run, verify_run

check = verify_run(find_run("run-20261031T182026Z-f9c3b25f"))
print(check.ok, check.problems)
```

`verify_run` checks the evidence first, then the outputs, then the committed bundle:

- `verify` checks the hash chain, the sequence, the payloads and the manifest of an evidence folder, or of a run that a store reads back.
- `verify_outputs` checks that `output/` holds exactly the recorded outputs, with their bytes.
- `verify_bundle` reads the events and the manifest from the committed bundle, through a provcat `Catalog`, and compares them with the folder.

Pass `store=` to check the run as a store holds it, too. With a `SqliteStore`, `verify_run` checks the rows of the run, and that the files in the run folder are the same as the rows.

Pass `catalog=` as a `Catalog`, or as a function that opens one. A function opens no catalog when the run has no bundle. Pass `bundle=` with the pinned URI of the bundle, when you do not trust the `bundle.json` in the run folder. `require_bundle=True` fails a run that has no bundle to compare with. When the local run folder is absent on disk, `verify_run` reads `manifest.json`, `events.jsonl`, payloads and outputs directly from the pinned catalog bundle through `read_bundle_file()`.

[provrun's page](provrun.md) lists what the evidence check covers.

## Write a run through a store

`run_file` and `run_agent` in provrun take `store=`. Without it, `run_file` opens the store that the run file names in `run: store:`, and without that it uses `FileStore()`. `provr --store URI run` takes the place of the run file's store.

```python
from provcat import Catalog
from provevi import SqliteStore
from provrun import RunFile, run_file_sync

outcome = run_file_sync(RunFile.load("run.yaml"), catalog=Catalog.open(), store=SqliteStore("evidence.db"))
```

A store is a subclass of `EvidenceStore`. Stores that answer cross-run lineage, evaluation, assessment and Elo queries subclass `QueryableEvidenceStore`. Its `open_run(run_id, folder)` returns a `RunWriter`, which appends lines, stores payloads by their SHA-256 through a `PayloadStore` (`FilePayloadStore` by default), and seals the run with its manifest.

`open_store(uri)` gives the store of a store URI, and `resolve_store_uri(uri)` resolves an explicit URI or falls back to `PROVEVI_STORE`. A store can also read a run back, with `read_run(run_id)`, which returns a `RunRecord`. The checks read a run through a `RunRecord`.

Local file-backed writers (`FileRunWriter` and `SqliteRunWriter`, which set `writes_local_files = True`) keep `events.jsonl` and `manifest.json` in `folder`, and by default store payloads under `folder/payloads/`. provrun commits that folder as the bundle. If a writer with `writes_local_files = True` keeps no `events.jsonl` and `manifest.json`, closing fails the run in both modes. Non-file writers (`writes_local_files = False`, the default on `RunWriter`) seal without local files in `folder`. A seal that fails always fails the run in both modes.

Before the seal, provrun treats any error from a writer as a lost event. The strict mode stops the run, and the lenient mode records the loss in the manifest.

## Keep the evidence in SQLite

`SqliteStore(path)` keeps the evidence of many runs in one SQLite file. Its store URI is `sqlite:///relative/path.db`, or `sqlite:////absolute/path.db`, as SQLAlchemy and MLflow write them.

- A relative path is fixed against the current folder when the store opens. So a run file's `store:` is relative to the folder you run `provr` in, not to the run file.
- `~` is your home folder.
- A URI with a query or a fragment, such as `?mode=ro`, is refused.

How the store writes:

- **Each event is a row as it happens.** The row is committed only once the line is also in the run's `events.jsonl`. If the file write or the commit fails, both are taken back, and the recorder counts the event as lost. If the process dies between the two, the file holds one more line than the rows, and the check against the store reports it.
- **The run folder holds the same files as the `file` store.** So the bundle that provrun commits is the same in both stores. By default, payload bytes live in the run's `payloads/` folder through `FilePayloadStore`, and the table records their hash, size and place. Passing `payload_store=` to `SqliteStore` routes payload writes and reads through that `PayloadStore` instead, and records its location descriptor in `provevi_payloads`.
- **Many runs can write one file at once,** from threads or from processes. A writer waits up to a minute for another one.
- **The file records its schema version.** Opening a file to write brings an older version up to date, one step at a time. A file of a newer provevi is refused. Version 1 called each agent class an experiment. Version 2 moves those rows to the agent tables, and fills each run's agent version from its events. Version 3 adds optional `app_uri` and `app_sha256` on runs, and `app_uri` and `exp_type` on experiments and experiment versions. Version 4 adds `provevi_assessment_meta` and `provevi_pairwise` for structured assessment metadata and blind A/B pairwise comparisons. Version 5 adds `run_kind` (`agent`, `dag`, `judge`, `script`, `tool`) and `depends_on_runs` on `provevi_runs`. `summary()` excludes `run_kind='dag'` coordinator runs, and `record_pairwise()` refuses them. Version 6 adds `project_uri`, `project_sha256` and `profile_pin` on `provevi_runs` and `project_uri` on experiments. Version 7 moves apps to 5-segment `app_uri` values on `provevi_runs` and drops the legacy `provevi_apps` table. Version 8 adds `session_id` on `provevi_runs` with `runs_of_session()`, backfilling older rows from `run_created` and checking `session_id` against tampering. Version 9 adds `surface` on `provevi_runs` with `runs_of_surface()`, backfilling older rows from `run_created` and checking `surface` against tampering. Version 10 adds `execution_id` on `provevi_runs` with `runs_of_execution()`. It backfills older rows from `run_created` and checks `execution_id` against tampering. It also accepts `run_paused` endings and maps them to status `paused`.
- **`SqliteStore(path, create=False)` only reads.** It writes nothing, and refuses a missing file, a file that holds no provevi evidence, and a file of another schema version. `prove` opens the store this way.
- **provevi uses SQLite's WAL mode only.** A writer puts the file in WAL mode, which stays in the file. Every connection checks it, and a file in any other mode is refused. Even to read, SQLite writes a side file next to a WAL file, so the file's folder must be writable.
- **A copy may leave WAL mode.** A copy made with `VACUUM INTO` is in another mode, so `prove` refuses it. Open the copy once to write, as `SqliteStore(path)` or `provr run` does, and it is in WAL mode again. A copy in a folder you cannot write must first be copied to one you can.
- **The schema is checked when the store opens.** provevi's tables, indexes and views must be exactly what its upgrade steps make. A file whose schema was changed is refused, because the queries read the views.
  - An extra index on a provevi table is allowed, since it cannot change what a query returns.
  - A trigger is refused if it is on a provevi table, or if its text names one.
- **A run sealed without its ending event** has the status `incomplete`.
- **The table names start with `provevi_`,** so the same file can also hold MLflow's tables.

| Table or view | What it holds |
|---|---|
| `provevi_runs` | One row for each run: its agent class and version, its `run_kind`, `depends_on_runs`, project and project digest, optional 5-segment `app_uri`, `profile_pin`, experiment and experiment pin, parent run, optional `session_id`, `surface` and `execution_id`, actor, status, times, mode, folder, last hash, manifest, and where its bundle was committed. |
| `provevi_run_params` | The agent, backend, model, mode, tools and limits of a run. |
| `provevi_agents` | One row for each agent class, with its first run. |
| `provevi_agent_versions` | One row for each version of an agent class, with the backend, model, tools and limits, and its first run. |
| `provevi_experiments` | One row for each experiment that a run named, with its optional `project_uri`, `exp_type` and first run. |
| `provevi_experiment_versions` | One row for each version of an experiment that a run named, with its pin, its file's SHA-256, optional `project_uri`, `exp_type` and first run. |
| `provevi_events` | Each event: its line, and its fields as columns, with the trace and span IDs. |
| `provevi_event_refs` | Each URI that an event names. |
| `provevi_payloads` | The SHA-256, size and place of each payload. |
| `provevi_assessments` | Judgements on a run or a span, written by `record_assessment()` and queried by `assessments()`. |
| `provevi_assessment_meta` | Optional structured metadata JSON for an assessment (such as scale bounds, rubric text or `judge_run_id`). |
| `provevi_pairwise` | Blind A/B pairwise comparison votes between two runs, written by `record_pairwise()` and ranked by `elo_ratings()`. |
| `provevi_grants`, `provevi_refusals`, `provevi_inputs`, `provevi_outputs` | Views over the events. |

The agent's `settings` may hold secrets, so the run's settings and the agent's versions leave them out. The `run_created` event still holds the whole spec, in the file as in `events.jsonl`.

A changed or deleted row fails the check:

- the chain covers each event's line;
- each row's columns and URIs must match its line;
- the run's manifest must match its hash;
- the run's org, domain, environment, actor, mode, parent run, `session_id`, `surface`, `execution_id`, status and times must be what its events say;
- so must its agent class and version, and its experiment, the experiment's pin and the file's hash;
- its settings, its agent class's row and version, its experiment's rows and its payload sizes must match its events and files;
- where its bundle was committed must match the run's `bundle.json`, if the store recorded it;
- the schema must be provevi's own, with no trigger on its tables.

The check of a run covers the rows that the run implies. So the check skips a row that no run reported, such as an agent class with no runs. The check does not cover the run's folder or the time of its seal. Nor does it cover which run came first for an agent class or an experiment version, or when. The first run fixes those, and no event of a later run does.

The store answers questions across runs:

| Method | Returns |
|---|---|
| `runs_reading(uri)` | The runs that staged `uri` as an input, by its URI or by a pinned version of it. |
| `runs_of_experiment(uri)` | The runs that named an experiment, by its URI or its name. A pinned URI gives the runs of that version. |
| `runs_of_experiments(uris)` | The runs across multiple compatible experiments, ordered chronologically, after checking `experiments_compatible`. |
| `runs_of_project(uri)` | The runs that belong to a project URI (directly or through an experiment version linked to that project). |
| `runs_of_app(uri)` | The runs that named a 5-segment user-facing app URI (`provevi_runs.app_uri`). |
| `runs_of_session(session_id)` | The runs linked to one multi-turn `session_id`, ordered chronologically. |
| `runs_of_surface(surface)` | The runs recorded on one access `surface` (such as `react_app`, `cli` or `api`), ordered chronologically. |
| `runs_of_execution(execution_id)` | The runs linked to one orchestrator `execution_id`, ordered by `started_at` and then `run_id`. `QueryableEvidenceStore` has a default fallback that returns `[]` for blank or non-string input, and `SqliteStore` runs an indexed query. |
| `runs_of_profile(profile_uri)` | The runs governed by a `profile://` URI (matching either the logical URI or a specific pin). |
| `runs_of_model(model_uri, ...)` | The runs that resolved a `model://` URI or matching pinned model ID, returned as `{"exact_uri": [...], "pinned_model_id": [...]}`. |
| `runs_of_agent_uri(agent_uri)` | The runs that resolved a cataloged `agent://` manifest URI. |
| `runs_of_image(image_uri, *, image_digest=None, org=None, env=None)` | The runs that used a cataloged `image://` URI (matching either the logical URI or a specific pin) or a given OCI image digest. |
| `runs_of_span(span_id)` | The runs that contain a span event with `span_id`. |
| `model_usage(run_ids)` | Aggregates run count, model call count and offline USD spend across the given `run_ids`. |
| `experiments(project=None, exp_type=None)` | The experiments that runs named, optionally filtered by project URI or compatibility type, with their numbers of versions and runs. |
| `comparable_experiments(uri)` | Other experiments in the store that share the same `project` or compatibility `type` as `uri`. |
| `experiment(uri)` | An experiment, with each version that runs reported and the runs of each. |
| `runs_of_agent(name, version=None)` | The runs of an agent class, or of one version of it, by its SHA-256 or the start of it. |
| `agents()` | The agent classes, with their numbers of versions and runs. |
| `agent(name)` | An agent class, with each version, its settings and its runs. |
| `run(run_id)` | The run's row, with its settings as `params`. |
| `access(run_id)` | The grants and refusals of a run, in order. |
| `inputs(run_id)` | The inputs that a run staged, with their pinned URIs. |
| `child_runs(run_id)` | Run IDs whose `parent_run` equals `run_id`, ordered by start time. |
| `record_assessment(...)` | Writes one assessment row (and optional metadata JSON) for a run or span without mutating run evidence. |
| `assessments(...)` | Lists assessments filtered by `run_id`, `target_kind`, `target_id`, `name`, `source` or `experiment`. |
| `delete_assessment(assessment_id)` | Deletes one assessment and its metadata by ID. |
| `record_pairwise(...)` | Records one blind A/B comparison vote (`a`, `b`, `tie`, `both_bad`) in `provevi_pairwise`. |
| `pairwise_votes(...)` | Lists pairwise votes filtered by `experiment`, `question_key` or `run_id`. |
| `elo_ratings(experiment=None, group_by="agent")` | Ranks agents, models or runs by Elo rating from recorded pairwise votes. |
| `summary(...)` | Aggregates run counts, tokens, offline USD cost, cache savings, latency percentiles, composite scores and Cohen's kappa. |

## Experiments and agent classes

An experiment is a question a team asks again and again in a project. It is a folder in the catalog, such as `experiment://acme/risk/dev/credit/q`, and it holds one file, `experiment.yaml`. A commit of the folder is a version, so the folder must be in a store with commits, such as lakeFS or a versioned bucket. [The design](provevi-design.md#experiments-agents-and-workflows) says why an experiment holds no agent spec.

```yaml
kind: agent-eval
description: Does a retrieval step raise accuracy on the revenue questions?
inputs:
  - data+table://acme/risk/dev/evals/revenue
metrics: [accuracy]
project: project://acme/risk/dev/revenue-assistant
type: revenue-qa
```

| Key | What it holds |
|---|---|
| `kind` | `agent-eval`, an agentic experiment for evals, or `ml`, a machine-learning experiment. |
| `description` | What the experiment asks. It must not be empty. |
| `inputs` | The URIs that every run of the experiment reads, such as an eval set or a dataset. |
| `metrics` | The names of the scores or metrics that each run reports. |
| `project` | Required `project://org/domain/env/project` URI matching the experiment's parent project. `write_experiment` fills this in automatically when omitted. |
| `type` | Optional freeform string used as a compatibility tag. Two experiments with the same `project` or the same `type` have comparable runs (`experiments_compatible(a, b)`). |

A file with another key is refused, and so is a single text where a list belongs. Writing `experiment.yaml` always writes `project` and omits unset `type`, so manifests keep canonical bytes and hashes.

`write_experiment(catalog, uri, experiment, message)` writes the file and commits the folder. It returns a `PinnedExperiment`, which holds the URI, the pin and the file's SHA-256. The pin is the URI with `?at=commit:...`. `read_experiment(catalog, uri)` reads the newest version, or the version that the URI's `?at=` names. Both go through the catalog's hooks. A store whose pin names no commit, such as an unrooted `file` store (or a rooted `file` store with `versioned: false`), is refused; a rooted `file` store (`versioned: true`, default) commits and pins via `.provcat/`.

A run names its experiment beside its agent. provrun records the fields `experiment`, `experiment_pin` and `experiment_sha256` in `run_created`. [provrun's page](provrun.md#name-the-experiment) shows the run file. The store keeps each version that runs report.

`verify_run` reads the file at the run's pin through the catalog, and checks its hash. The pin must name a commit, because a branch moves. A run may name a branch, such as `?at=branch:main`, and its pin is then the branch's commit at the start of the run. With no catalog, a run that names an experiment does not verify.

You do not declare an agent class. The store finds it in the runs, as the agent's name in the run's org, domain and environment. A version of the class is the SHA-256 of the agent's spec without its `prompt` and `inputs`. So runs that ask other questions of one agent are one version, and changed instructions or a new model make a new one.

The hash covers the agent's `settings`, so a changed key in them makes a new version too, though the store's tables of parameters and agent versions never hold the settings. The `run_created` event still holds them, as part of the whole spec. A run also records its `parent_run`, when provrun sets it, for a run that another run started.

The copy in MLflow goes in the experiment that the run names, or else in one named for its agent class.

## Projects, user-facing apps and profiles

Top-level workspaces are registered in provcat's `projects` configuration section (YAML or etcd) under a logical URI such as `project://acme/risk/prod/revenue-assistant`. Its metadata stays in configuration, not in a data store, and it sits above experiments, agents and runs.

```yaml
projects:
  "project://acme/risk/prod/revenue-assistant":
    kind: agent
    description: Revenue Q&A assistant over quarterly filings.
    owner: risk-ml@example.com
    default_experiment: experiment://acme/risk/prod/revenue/baseline
    canary_experiments:
      - experiment://acme/risk/prod/revenue/canary-v2
    experiments:
      - experiment://acme/risk/dev/revenue/eval-q4
    agents:
      - acme/risk/prod/revenue-agent
    entrypoint: runs/revenue.yaml
    supports_online: true
```

| Key | What it holds |
|---|---|
| `kind` | `agent`, `eval`, `workflow` or `service`. |
| `description` | Short summary of what the project does. It must not be empty. |
| `owner` | Optional owning team or email. |
| `default_experiment` | Optional `experiment://` URI used for steady-state production runs when no explicit experiment is passed. |
| `canary_experiments` | Optional list of active canary `experiment://` URIs compared against `default_experiment`. |
| `experiments` | Optional list of eval or research `experiment://` URIs linked to this project. |
| `agents` | Optional list of agent class names linked to this project. |
| `entrypoint` | Optional single-line path to a script or run file that launches the project. |
| `supports_online` | Optional boolean (`true` or `false`) for whether the project accepts an online mode. |

A record with another key is refused, and so is a single text where a list belongs. `provevi.projects` provides `ProjectManifest`, `ProjectRecord`, `list_projects`, `read_project`, `write_project` and `delete_project` to read and update the `projects` section through `ConfigSource.save()`. User-facing 5-segment apps (`app://org/domain/env/project/app_name`) live in provcat's `apps` section (YAML or etcd, tenant-isolated on `org`), with `provevi.apps` (`AppManifest`, `AppRecord`, `project_of_app`, `list_apps`, `read_app`, `write_app`, `delete_app`) and `prove app list|show|write|delete`. Each app links to its owning project (`project://org/domain/env/project`), binds a `profile_uri` / `profile_pin`, declares `surfaces`, `entrypoints` and `status` (`draft`, `active`, `paused`, `retired`), and associates one or more experiments (`default_experiment`, `canary_experiments`, `experiments`) owned by that project.

In SQLite Schema v10, `provevi_runs`, `provevi_experiments` and `provevi_experiment_versions` store `project_uri` and `project_sha256`. `provevi_runs` also records `app_uri`, `profile_pin`, `session_id`, `surface` and `execution_id`. The store accepts `run_paused` endings and stores them with status `paused`. Schema v7 dropped the removed `provevi_apps` table because apps now live in catalog configuration. `SqliteStore` provides `runs_of_project`, `runs_of_app`, `runs_of_profile`, `runs_of_session`, `runs_of_surface`, `runs_of_execution`, `runs_of_model`, `runs_of_agent_uri`, `runs_of_image`, and `model_usage`.

Governance and runtime profiles live in the catalog under `profile://org/domain/env/name` as inheritable YAML files. `provevi.profiles` gives `resolve_profile`, `read_profile`, `read_profile_chain`, `write_profile`, `compile_profile_policy`, and `convert_wrapped_profile`. That converter unwraps `{value, type, description, allowed_values}` metadata leaves into a flat `profile.yaml` and warns about dropped unknown sections. Resolution merges nested mappings recursively, records dotted `field_origins`, and warns when a child loosens a control. It checks sandbox (`sandbox.network_mode`, `sandbox.read_only_rootfs`), surface (`surfaces.allowed_surface_types`), data (`data.db.read_only`, `data.db.max_rows`), execution, tool, and access rules.

`ProfilePolicy` enforces `network_mode`, runtime isolation, agent limits, and allowlists or denylists for models, backends, tools, and URI schemes. It also checks MCP servers (by name or `mcp://org/domain/env/name` URI), container images (`check_image`), surface types (`check_surface`), and `human_in_loop` approval rules (`HumanInLoopPolicy`, `ApprovalRule`, `matching_approval_rules`). See [Cataloged container images](images.md) for the container image policy fields.

For `human_in_loop`, `HITL_QUORUM_POLICIES` supports `"first"`. Deadlines default to `DEFAULT_HITL_DEADLINE_SECONDS` (`86400`, 24 hours) and cannot exceed `MAX_HITL_DEADLINE_SECONDS` (`315_360_000`, 10 years). In `strict` inheritance mode, a child profile may turn on `human_in_loop.enabled`, set `forbid_self_approval: true`, lower `default_deadline_seconds`, tighten parent rules, or append new rules. Resolution raises `ProveviError` if a child profile:

- drops a parent rule or changes its `mcp_server`
- drops entries from `tools`
- widens or clears `required_roles`
- clears `forbid_self_approval`, or raises or clears `deadline_seconds`

## Check a telemetry policy

During a run, provrun turns off each path by which a library records or sends data, such as MLflow's autolog and LiteLLM's callbacks. Phase 3 of [the plan](provevi-plan.md) gives the steps, and [Library telemetry](provevi-research/library-telemetry.md) gives the research. The operator approves exceptions in a telemetry policy. provevi reads and checks the policy, and provrun applies it.

A policy is a YAML or JSON file:

```yaml
version: 1
libraries:
  pydantic-ai:
    versions: ">=2.64,<2.65"
    telemetry: [logfire]
  litellm:
    versions: "==1.83.0"
destinations:
  logfire:
    kind: logfire
    receives: usage
    endpoint: https://logfire-us.pydantic.dev
hosts:
  - api.anthropic.com
  - .amazonaws.com
  - logfire-us.pydantic.dev
```

| Key | What it holds |
|---|---|
| `version` | `1`, the format of the file. |
| `libraries` | Each approved library, by its distribution name. `versions` is the versions that were tested, as a version specifier. `telemetry` is the destinations that its instrumentation may feed. |
| `destinations` | Each place outside the evidence that spans may go to. `kind` is `logfire`, `otlp`, `mlflow` or `live`. `receives` is `names`, `usage` or `bodies`. `endpoint` is an http or https URL, and its host must be in `hosts`. An `mlflow` endpoint may also be a database URL, such as `postgresql://db.example.com/mlflow` or `sqlite:////srv/mlflow.db`. An `mlflow` destination may leave the endpoint out, for the copy in the store's own file. A `live` destination, a viewer of a run's live feed, has no endpoint. An endpoint names no user and no password, because the policy holds no secrets. |
| `hosts` | The hosts that destinations may send to. provevi checks each endpoint's host against this list, and the list is a record for the firewall. Neither provevi nor provrun limits where a run connects, because that is the job of the firewall or the container. An entry with a leading dot, such as `.amazonaws.com`, names each host under the domain, but not the domain itself. A dotted entry needs two labels at least, so `.com` is refused. |

A library or a destination that the policy does not name gets nothing. A run with no policy file gets `TelemetryPolicy.deny_all()`, which approves nothing. The loader refuses an unknown key, a key named twice in one mapping, and a `version` that is not the integer `1`. It reports every problem in the file at once. A library installed as a local build, such as `2.64.0+patched`, passes only if `versions` names the local build.

**What a destination receives.** `names` is the names, models, providers and IDs of each span, its error type, its finish reasons, and the server's address and port. `usage` adds the token counts, the cost, and the temperature, `max_tokens` and `top_p` of the request. `bodies` adds every other attribute, such as the messages and the tool arguments.

An attribute that provevi does not know counts as a body, so a new attribute never leaves at a lower level.

provevi also checks each value. A `names` attribute must hold one word of at most 200 characters, with no space. A `usage` attribute must hold numbers. Any other value counts as a body, because it may hold text from a prompt. `attributes_for(attributes, level)` gives what a destination receives. `split_body(attributes)` takes the bodies out of a span's attributes, so that the evidence keeps them in a payload, not in the event.

A secret or a path can pass the test of a name, such as `https://user:password@host` or `token=x`. `plain_name(value)` is stricter. It refuses a URL, and a user and password in either order, such as `user:password@host` or `user@host:password`. It refuses a setting with `=`, a path from `/`, and a `.` or `..` segment. It refuses a path with more than one `/`, such as `tmp/a/b`, though `openai/gpt-4o-mini` stays plain.

A path need not start with `/`, so `plain_name` also refuses one that looks like a machine's file, in any case:

- a path with a hidden part, such as `home/someone/.ssh/id_rsa` or `x/.env`;
- a path from a drive, such as `C:/Users/someone`;
- a path from `home`, `Users`, `root`, `etc`, `private`, `Volumes`, `tmp` or `var`, such as `etc/passwd`, or through a home, such as `data/home/someone/x`;
- a path two folders deep from another folder of the root, such as `run/secrets/x`, `opt/app/x` or `proc/self/environ`;
- a path that ends in a file of keys or settings, such as `x/key.pem`, `x/key.pem.bak`, `x/config.yaml`, `x/kubeconfig` or `x/id_rsa.pub`.

It refuses a path with a part that is a URL's scheme, a host or an email, anywhere before a `/`. Examples are `https:/host/x`, `s3:/bucket/key`, `x/host.com/a`, `127.1/x`, `db:5432/x` and `x/user@host.com/a`. The hosts `hf.co`, `huggingface.co`, `modelscope.cn` and `registry.ollama.ai` start real model names in Ollama, so they stay plain. PydanticAI's `groq:meta-llama/x` stays plain too, because `groq` is not a scheme of storage or the web, such as `s3` or `https`.

The list of schemes cannot hold every one, so a scheme that is not on it passes, written as `name:bucket/x`. A host or an email with no path passes, such as `host.com` or `user@host.com`. So does an IP address written as one number, such as `2130706433/x`.

A shape test cannot catch every path. A path with one `/` to a file of another name passes under any key, such as `x/notes`. A model's name may have more than one `/`, so under a model key a deeper path passes too, such as `scratch/x/notes`. One word passes, such as `id_rsa` or `.env`.

Some model names have more than one `/`, such as `openrouter/meta-llama/llama-3-70b` or a Vertex model's path. So `plain_name(value, declared=[...])` lets a text in `declared` have more, though it must pass every other test. `plain_attribute(key, value)` declares the value when its key names a model, such as `gen_ai.request.model`, and declares each name in a list under such a key. The keys are in `MODEL_KEYS`.

A library's plain `model` key is not one of them, because it may hold anything, such as a folder of weights. provrun's own `model` key names the run file's model, so the copy's settings and the live feed's events use `RUN_MODEL_KEYS`. It adds `model`, and `answered_by`, the model that the provider says answered. The copy in MLflow checks each setting and attribute with `plain_attribute`. A mapping, such as MLflow's token usage, goes in only if each of its keys is a plain name.

`plain_name` also refuses a common API key or token, by its start and the run of characters after it. Examples are `sk-…` keys, Stripe's `sk_live_…`, GitHub's `ghp_…`, Slack's `xoxb-…`, AWS's `AKIA…`, Hugging Face's `hf_…` and JSON web tokens, `eyJ…`. A name such as `hf_transfer` or `sk-learn` is too short to be a key, so it stays plain. A shape test cannot catch every secret, so a secret written as a plain word still passes. `plain_name` also refuses a name such as `ns:model@tag`, which looks like `user:password@host`. A number and a yes or no are plain.

`plain_span_name(name)` takes one or two plain words, such as `chat gpt-4o`. The copy in MLflow uses both below `bodies`, and so do provrun's senders. provrun's senders check attributes with `plain_attribute` too, so they keep a model's name that has more than one `/`.

**Narrow the policy for one run.** `policy.narrow(section)` reads a run file's `telemetry` section. The section has the keys `libraries`, `destinations` and `hosts`, and each one replaces the policy's list with a smaller one. A destination can receive a lower level, and a library can feed fewer destinations. The section cannot change versions, kinds or endpoints.

A destination whose endpoint is on a host that the section cuts is dropped too, and no library feeds it. A destination that the section names itself, in `destinations` or in a library's `telemetry`, is refused instead, because the section contradicts itself. If the section would widen the policy in any way, `narrow` raises `ProveviError`.

**Match a variable to a destination.** A run finds its destinations in the user's variables, such as `OTEL_EXPORTER_OTLP_ENDPOINT` and `MLFLOW_TRACKING_URI`. `policy.match_destination(kind, url)` gives the destination of that kind whose endpoint is the URL, or `None`. provrun sends nothing to a URL with no match, and writes `telemetry_blocked` with the path `destination`.

Before the match, `normal_endpoint` puts both URLs in one form. It lowercases the scheme and the host, and adds the default port. It drops a trailing `/`, and a database driver such as `+psycopg`. It drops the user and the password of a database URL. A sqlite URL keeps only its absolute path, with its trailing `/` if it has one.

`normal_endpoint` refuses a URL that two URL parsers could read as two places. Such a URL matches no destination. It refuses:

- a backslash, a space, a control character or a `#`, because a database library reads no fragment, so `#@evil.example` names another host;
- a host that is not ASCII, because the two standards of international names read some hosts, such as `faß.de`, as two hosts;
- a user or a password in an `http` or `https` URL;
- a `%` in the host, or a list of hosts;
- a port of 0, or an empty port;
- a path with `%`, with `.` or `..` segments, or with `//`;
- a query, because a query such as `?host=` can name another server. A database URL may still carry a few settings that name no place. They are `sslmode`, `connect_timeout` and `application_name` for Postgres, and `charset` and `connect_timeout` for MySQL. The match ignores them, except `sslmode`. So a policy endpoint that ends in `?sslmode=require` matches only a URL that asks for TLS;
- an `mssql` URL with no port or no database, because ODBC can read its host as the name of a data source;
- a driver such as `+x` on an `http` or `https` scheme;
- a sqlite URL with a relative path.

Some variables send a matched URL somewhere else. `HTTPS_PROXY` sends it through a proxy, and `PGHOSTADDR` makes Postgres connect to another address. provrun's senders ignore the proxy variables, and a run records which of them were set. [provrun's page](provrun.md#control-of-library-telemetry) says how. The copy in MLflow refuses to run while one of them is set, as the next section says.

A policy endpoint holds no user and no password, because the policy holds no secrets. Its host must be in `hosts`.

`otlp_traces_target(environ)` gives the protocol and the address to which provrun's OpenTelemetry exporter sends traces. It follows the OpenTelemetry specification:

- `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` wins, as it is.
- Otherwise `OTEL_EXPORTER_OTLP_ENDPOINT` is used, with `/v1/traces` added over HTTP.
- The protocol comes from `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`, then `OTEL_EXPORTER_OTLP_PROTOCOL`, then `OTEL_TRACES_EXPORTER`. It is `http/protobuf` when none is set.
- A variable that is set but empty counts as not set.

It gives `None` when neither endpoint variable is set. provrun then makes no OTLP exporter. An OpenTelemetry library left to itself would send to `localhost:4318` instead.

An MLflow destination needs the tracking URI too. provrun sets it on the client itself. When `MLFLOW_TRACKING_URI` is unset, MLflow's default is not the evidence store's file.

This program matches three URLs against a policy with two destinations:

```python
from provevi import TelemetryPolicy, otlp_traces_target

policy = TelemetryPolicy.from_dict(
    {
        "version": 1,
        "destinations": {
            "collector": {"kind": "otlp", "receives": "usage", "endpoint": "https://otel.example.com/v1/traces"},
            "tracking": {"kind": "mlflow", "receives": "bodies", "endpoint": "postgresql://db.example.com/mlflow"},
        },
        "hosts": ["otel.example.com", "db.example.com"],
    }
)
protocol, url = otlp_traces_target({"OTEL_EXPORTER_OTLP_ENDPOINT": "https://OTEL.example.com:443/"})
print(protocol, url, "->", policy.match_destination("otlp", url).name)
print(policy.match_destination("mlflow", "postgresql+psycopg://u:pw@db.example.com:5432/mlflow").name)
print(policy.match_destination("otlp", "https://evil.example@otel.example.com/v1/traces"))
```

It prints:

```
http/protobuf https://OTEL.example.com:443/v1/traces -> collector
tracking
None
```

**Record what was blocked.** provrun writes a `telemetry_blocked` event for each attempt that the policy blocked. `blocked_data(path, library=..., detail=...)` gives its data, where `path` names what was blocked, such as `litellm.callbacks` or `network`. `policy.digest()` is the SHA-256 of the policy, for a run to record which policy it ran under.

`prove policy FILE` checks a policy file, and checks the installed version of each approved library. The file below is in the repository:

```
$ uv run prove policy packages/provevi/tests/data/telemetry-policy.yaml
packages/provevi/tests/data/telemetry-policy.yaml: sha256 927ccec8f74bf254aaae11282df1f64dfc73f6291e6dd50b3c83faa22e313b03
  library litellm ==1.83.0 feeds nothing
  library pydantic-ai >=2.64,<2.65 feeds logfire
  destination logfire (logfire) receives usage at https://logfire-us.pydantic.dev
  hosts: api.anthropic.com, .amazonaws.com, logfire-us.pydantic.dev
```

If an approved library is installed at a version that the policy does not name, `prove policy` says so and exits with 1. With `versions: ">=2.65"` for pydantic-ai, it printed:

```
prove: pydantic-ai 2.64.0 is installed, but the policy approves >=2.65
```

`prove telemetry RUN` prints the `telemetry_blocked` and `telemetry_problem` events of a run, one on each line, with the sequence number and the time. A blocked attempt shows `blocked`, the path, the library and the detail. A problem, such as a library that set up its own telemetry, shows `problem` and its text. If the run has neither, it prints `RUN: no blocked attempts and no problems`.

## Copy a run into MLflow

The evidence is the record of a run. MLflow holds a copy, so that its viewer can show the run, search runs and add judgements. `copy_run(store, run_id, policy)` makes the copy, and `prove mlflow RUN` calls it. The copy needs the extra `provevi[mlflow]`, which installs MLflow 3.17.

**Where the copy goes.** `MLFLOW_TRACKING_URI` names the place, and the policy must approve it:

- An `http` or `https` URL is an MLflow tracking server.
- A database URL, such as `postgresql://db.example.com/mlflow`, is MLflow's tables in that database.
- With the variable unset, the copy goes into the `sqlite` store's own file, beside provevi's tables. The policy approves this with an `mlflow` destination that has no endpoint.

The destination that matches gives the level. A place that no destination matches gets nothing, and `prove mlflow` exits with 1. `prove mlflow` reads the policy from `--policy FILE`, or else from the file that `PROVRUN_TELEMETRY_POLICY` names, as provrun does. With neither, the policy approves nothing.

**What the copy holds.** The copy makes an MLflow experiment named for the run's experiment, or else for its agent class, and one MLflow run, tagged `provrun.run_id`. MLflow picks its own run ID, so provevi finds the copy by the tag. The run's trace keeps provrun's trace and span IDs. Each step is a span from its start to its end, under the root span of the run.

| Level | What the copy holds |
|---|---|
| `names` | The experiment, the run with its tags, the settings that are names, but no name that holds a URL, a password, a setting such as `token=`, a path from `/` or a path with more than one `/`, though a model's name may have more. A name such as `ns:model@tag` looks like `user:password@host`, so it stays out too. The copy holds each input's SHA-256, and the spans with their names, models and IDs. A part of the experiment's name that is not a name, such as an agent called with free text, shows as the part's label, such as `agent` or `project`. A name whose whole looks like a path, such as `home/someone/.ssh/id_rsa`, shows as its labels and a short hash of it, such as `org/domain/env/project/name-1a2b3c4d`. So two such experiments stay apart. An input whose name is not a name is called `input`. |
| `usage` | Also the token counts (`input_tokens`, `output_tokens`, `cached_tokens`, `reasoning_tokens`) and offline USD costs (`cost_usd` as `mlflow.llm.cost`, `saved_cache_cost_usd`) on the spans, and the counts of tokens, calls and costs as the run's metrics. |
| `bodies` | Also every other setting, each input's URIs, each step's data and URIs, the request and response of each model call, and the events that had no span, as events of the root span. |

The store's assessments of the run and of its spans go onto the trace. Below `bodies`, an assessment whose name is not a name stays out, and one whose author is not a name shows `provevi` as its author. Its value goes in at `names` if it is a name or a yes or no, and at `usage` if it is a number too. A rationale goes only with `bodies`.

**A library's spans.** provrun writes the span of an approved library, such as PydanticAI, as a `span_recorded` event. The copy makes it a span of the trace, with its own name, times and status. It does so only if the policy lets that library feed the MLflow destination. Its names and usage come from the event. With `bodies`, its other attributes and its events come from the payload.

**Which library made a span.** A span names its library only by its scope, a label that its code picks, such as `pydantic-ai`. `span_libraries(scope)` gives the names that the policy may know that library by. It never guesses, so a span that it cannot place goes nowhere:

- the scope's own name counts only if a library of that name is installed, because any code can call its scope `litellm`. A name with a dot, such as `pydantic.ai`, is a module path, so it does not count this way;
- the library whose files hold the scope's module counts, such as `pydantic-ai-slim` for `pydantic_ai`. A made-up module, such as `pydantic_ai.evil`, is held by no library;
- when Python cannot read what is installed, no name counts.

A scope is still a label that code picks. Any code in the run can call its tracer `pydantic_ai`, and its spans then count as PydanticAI's. So to approve a library is to approve any code in the run that uses its name. That code already runs in the run's own process, so the policy cannot keep it from the run's data.

`span_libraries` reads the installed packages once in a process, because reading them takes most of a second. It does not see a library that is installed or removed after that. `distribution_of` reads them on each call.

`distribution_of(module)` gives one name for a report, such as the library that a blocked attempt came from. It guesses when it cannot tell, so no approval of the policy depends on it.

**What the copy guards.** Before it writes, the copy checks the run's chain, as `prove verify` does, and refuses a run that does not verify. A run ID must be letters, digits, `_`, `.` and `-`, because the copy searches MLflow for it.

Some variables would send the copy somewhere the policy did not approve. The copy refuses to run while one is set. For a tracking server, these are `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY`, in either case. For Postgres, they are `PGHOST`, `PGHOSTADDR`, `PGPORT`, `PGDATABASE`, `PGSERVICE`, `PGSERVICEFILE`, `PGSYSCONFDIR`, `PGSSLMODE` and `PGREQUIRESSL`. For MySQL, they are `MYSQL_HOST`, `MYSQL_TCP_PORT`, `MYSQL_UNIX_PORT` and `MYSQL_PWD`.

Variables that change which servers the copy trusts are refused too. They are `MLFLOW_TRACKING_INSECURE_TLS`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE` and `MLFLOW_TRACKING_SERVER_CERT_PATH`, and `MLFLOW_TRACKING_AUTH`, which loads a plugin.

`refuse_redirects(url, environ)` makes this check alone, and raises `ProveviError` naming the variables. provrun calls it as a run starts, so that the run records a copy that would be refused.

macOS and Windows can name a proxy in the system settings, with no variable set. The copy sets `NO_PROXY` to `*` while it runs, so MLflow's HTTP client uses no proxy.

It writes whole spans through MLflow's store, so MLflow adds nothing of its own, such as the user name or the git commit. MLflow's usage telemetry is off. MLflow prices a model call with LiteLLM if it can import it, and importing LiteLLM fetches a price table from the network. So the copy keeps LiteLLM out, and MLflow uses the price table that it ships.

A SQLite file is put in WAL mode before MLflow opens it, with or without a driver such as `sqlite+pysqlite`. The copy puts back the MLflow variables that it sets. MLflow's artifacts go in a folder next to the SQLite file, not in the current folder.

If a copy fails part way, it deletes its run and its trace, as a rebuild deletes the first copy. An experiment that it made stays, empty. A database that cannot be reached gives an error, with no password in it. A store makes one copy at a time. The copy holds a lock file next to the store's file, or in the runs root for the `file` store.

A copy that is killed cannot delete anything, as when provrun stops a copy that takes too long. So the run has the tag `provevi.copy.unfinished` from the moment it is made. The copy removes the tag when the run is whole, after it marks the run `FINISHED` or `FAILED`. A run that ends with `run_paused` is marked `FINISHED`, and its root span records no error. A run that keeps the tag is part of a copy. A new copy of the same run into the same experiment deletes it.

The killed copy may also leave a trace that it did not link to its run yet. The next copy deletes that trace if the trace's run span names the same run. A copy at another level can go to another experiment, when a part of the experiment's name is not a name. Such a copy leaves the killed copy in place.

**Copy again to rebuild.** A second copy of the same run deletes the first, with its trace, and writes it again. So the copy can be deleted and rebuilt from the evidence at any time.

In a database, the first copy's rows are deleted for good, with its inputs, and each dataset that no run names any more. MLflow shares one dataset row among the runs of an experiment. So a dataset's digest is of its name and its source, and a copy never points at a row written at another level. A tracking server only marks the first copy's run as deleted, and keeps its params and tags until its owner runs `mlflow gc`.

This example runs the agent of [the provrun tour](provrun-tour.md) on a local file, with the model's answer mocked, into a `sqlite` store. The policy file `/tmp/provevi-mlflow/policy.yaml` approves the store's own file at `usage`:

```yaml
version: 1
destinations:
  viewer:
    kind: mlflow
    receives: usage
```

Without the policy, nothing is copied. With it, the run is copied, and a second copy replaces the first. A tracking URI that the policy does not name is refused:

```
$ export S=sqlite:////tmp/provevi-mlflow/evidence.db
$ uv run prove --store $S mlflow run-20261102T191147Z-d573ce99
prove: the telemetry policy approves no mlflow destination for the store's own file (MLFLOW_TRACKING_URI is unset)

$ uv run prove --store $S mlflow run-20261102T191147Z-d573ce99 --policy /tmp/provevi-mlflow/policy.yaml
run-20261102T191147Z-d573ce99: copied to MLflow at sqlite:////private/tmp/provevi-mlflow/evidence.db, destination viewer, level usage
  experiment 1, MLflow run 542b1c611ed14d38aff7784d9557ca9f, trace tr-369c7182fc0007833cd3d866168b5e95 with 7 spans

$ uv run prove --store $S mlflow run-20261102T191147Z-d573ce99 --policy /tmp/provevi-mlflow/policy.yaml
run-20261102T191147Z-d573ce99: copied to MLflow at sqlite:////private/tmp/provevi-mlflow/evidence.db, destination viewer, level usage
  experiment 1, MLflow run f2845cc102a24a7e8c7e673f645a1a8d, trace tr-369c7182fc0007833cd3d866168b5e95 with 7 spans
  deleted the earlier copy, MLflow run 542b1c611ed14d38aff7784d9557ca9f

$ MLFLOW_TRACKING_URI=https://mlflow.example.com uv run prove --store $S mlflow run-20261102T191147Z-d573ce99 --policy /tmp/provevi-mlflow/policy.yaml
prove: the telemetry policy approves no mlflow destination for MLFLOW_TRACKING_URI https://mlflow.example.com:443
```

On macOS, `/tmp` is a link to `/private/tmp`, so the store's path shows as `/private/tmp`.

`prove ui` opens MLflow's viewer on the store's own file. It listens on 127.0.0.1 only, at port 5000, or at the port that `--port` gives. It passes MLflow no `MLFLOW_` or `OTEL_` variable of the shell:

```
$ uv run prove --store $S ui --port 5088
MLflow's viewer on /private/tmp/provevi-mlflow/evidence.db: http://127.0.0.1:5088
```

provrun makes the copy itself when a run is sealed, if the policy approves an MLflow place, as [provrun's page](provrun.md#copy-a-sealed-run-into-mlflow) says. `prove mlflow RUN` makes the copy again for one run. `prove mlflow --experiment URI` batch-copies every completed, verified non-DAG run of an experiment in a SQLite store, skipping incomplete or unverified runs. Pass `--level names|usage|bodies` to clamp the export level within the matched policy destination's ceiling.

## Show a run to a live viewer

provrun can give a live feed of a run, which a program such as a web app streams to a browser. provevi decides what the viewer may see. The policy names the viewer as a destination of kind `live`, with a level and no endpoint:

```yaml
destinations:
  browser:
    kind: live
    receives: names
```

`policy.live_level()` gives that level, or `None` when the policy names no live viewer. With `None`, a run shows nothing live. A policy names one live viewer at most, and no library feeds it. A library's spans reach the viewer as `span_recorded` events. A run file can lower the level with `narrow`, as for any destination.

The feed is a list of items, each a JSON object with a `type` and `n`, its number in the feed from 1:

| Item | What it holds |
|---|---|
| `event` | One evidence event: its run, `seq`, time, type as `event`, component, actor and data, cut to the level. At `bodies`, also its refs and payload. |
| `text` | Text of the model's answer, only at `bodies`. Live, it comes in pieces of any size. A viewer adds the pieces in order. |
| `done` | The end: the run's `status`, `completed`, `paused`, `failed` or `cancelled`, and its `run_id`. |

`shown_at(event, level, record=None)` gives the `event` item of one event, or `None` when the level is `None`:

- Below `bodies`, the item keeps only the data under keys that hold names or counts, such as `model`, `status`, `sha256` and `input_tokens`. Any other key stays out. It may hold what a person or a model wrote, such as a note's text, a purpose or a file's name.
- At `names`, a listed key's value shows if it passes `plain_attribute` with `RUN_MODEL_KEYS`. A run's `parent_run`, `execution_id`, `project_sha256` and `experiment_type` are among the listed keys. The keys `attempt_index` and `fencing_epoch` also show when their values are integers and not booleans. Its `experiment` and `experiment_pin` show if `plain_experiment` says so. It lets through only an `experiment://` URI of plain parts, with no selector or with `?at=commit:` and a hash. So a URI that names a branch stays out. Its `project`, `experiment_project` and `app_instance` show if `plain_project` or `plain_app` says so, letting through only a `project://` or `app://` URI of plain parts with no selector. The component and the actor show if each is a plain name. A library span's attributes are cut as for any destination, and its name shows if `plain_span_name` says so.
- `usage` adds the counts and timings, such as token counts, and the usage attributes of a library's span. A mapping among them shows only if each of its keys is a plain name.
- `bodies` adds all the data, the refs, the component and the actor. With `record`, it adds the payload too.

`replay(store, run_id, level, *, folder=None, catalog=None, runs_root=None)` gives the feed of a run that has ended, from its evidence, so a viewer that connects after the end sees the same items. It checks the run's chain first, before the first item. It refuses a run that does not verify, and a run that has not ended does not verify. Pass `runs_root` or a `provcat` `Catalog` via `catalog` to resolve missing local payloads from a relocated runs folder or the run's committed `pinned_bundle` before verifying. Each answer comes as one `text` item, the whole answer of one model call. A stream that failed part way gives its text so far, after its `step_failed` event.

A live feed builds its `text` items with the same two functions as `replay`. `payload_of(record, digest)` reads one payload of a run, as JSON if it is JSON, or else as text. `answer_of(payload)` gives the text of a model call's answer from its payload, or `None` when the payload holds no answer. `payload_of` cuts nothing by level, so only `shown_at` and `replay` decide what a viewer sees.

A run that provrun cancelled ends with `run_failed`, whose error is `CancelledError`, and replays as `cancelled`. A run that pauses ends with `run_paused` and replays as `paused`. `folder=` names the run's evidence folder. When `folder=` is left out, the file store finds the folder itself. Step 8 of [the tour](provevi-tour.md) replays a run.

## The command `prove`

`prove` reads and checks immutable runs written by provrun. Commands that write record companion evaluation rows (`prove assess`, `prove pairwise`), manage cataloged projects, apps, profiles, experiments, reference answers and saved filters, or copy sealed runs into MLflow (`prove mlflow`). Run evidence stays untouched.

| Command | What it does |
|---|---|
| `prove runs [FILTERS]` | Lists run IDs (or JSON summaries with `--json`). Combines `--reading URI`, `--experiment URI`, `--project URI`, `--app URI`, `--agent NAME`, `--status STATUS`, `--question KEY`, `--model MODEL` and `--limit N`. |
| `prove project list\|show\|write\|delete` | Lists, inspects, creates or updates, and deletes cataloged `project://` manifests in provcat configuration (`--config`, `--tenant`, `--prefix`, `--json`). |
| `prove app list\|show\|write\|delete` | Lists, inspects, creates or updates, and deletes 5-segment user-facing `app://org/domain/env/project/app_name` records in provcat configuration (`--config`, `--tenant`, `--project`, `--status`, `--default-experiment`, `--canary-experiment`, `--experiment`, `--profile`, `--profile-pin`, `--surface`, `--entrypoint`, `--update-pin`, `--input-schema`, `--clear-input-schema`, `--ui-doc`, `--clear-ui-doc`, `--json`). |
| `prove profile list\|show\|resolve\|write` | Discovers, shows raw YAML and ancestor chains, resolves merged config with control-loosening warnings, and commits `profile://` YAML files (`--config`, `--tenant`, `--prefix`, `--file`, `-m`, `--json`). |
| `prove experiments` | Lists experiments from SQLite, optionally filtered by `--project` (`--app`) and `--type TAG`. With `--config`, merges zero-run `experiment.yaml` folders discovered in the catalog (`--tenant`, `--json`). |
| `prove experiment show URI` | Prints each version of an experiment that runs reported, and its runs. With `--config` (and `--tenant`), also prints the newest catalog version and falls back to the catalog for zero-run experiments (`--json`). |
| `prove experiment write URI` | Writes and commits `experiment.yaml` through provcat (`--kind`, `--description`, `--input`, `--metric`, `--project`/`--app`, `--type`, `-m`, `--config`, `--tenant`, `--json`). |
| `prove experiment diff URI PIN_A PIN_B` | Prints a unified diff between two pinned `experiment.yaml` versions. Each pin may be a full pinned URI, `commit:<id>` or a bare commit ID (`--config`, `--tenant`, `--json`). |
| `prove experiment compare EXP_A EXP_B [MORE ...]` | Checks compatibility across experiments and prints combined runs, counts, cost, p50 latency and scores (`--json`). |
| `prove agents` | Lists the agent classes, with their numbers of versions and runs. |
| `prove agent show NAME` | Prints each version of an agent class, with its settings and its runs. |
| `prove agent diff NAME SHA_A SHA_B` | Prints a unified diff and change list of recorded settings between two observed spec SHA-256 versions, matched by full hash or unique prefix (`--json`). |
| `prove access RUN` | Prints the grants and refusals of a run. |
| `prove show RUN` | Prints the events of a run. |
| `prove trace RUN` | Prints a structured span and LLM-call tree for one run with timestamps, offsets, durations, token totals and USD cost (`--json`). |
| `prove replay RUN` | Replays a verified run's live feed through `provevi.live.replay` (`--level names\|usage\|bodies`, `--policy FILE`, `--json`). |
| `prove outputs RUN` | Lists recorded output artifacts, or reads and extracts one with `--path RELPATH` and optional `--out FILE`, verifying SHA-256 (`--config`, `--tenant`, `--json`). |
| `prove payloads RUN [SHA256]` | Lists content-addressed evidence payloads, or inspects and extracts one by full SHA-256 or unique 8+ hex prefix with optional `--out FILE`, verifying its hash (`--config`, `--tenant`, `--json`). |
| `prove telemetry RUN` | Prints the attempts that the telemetry policy blocked in a run, and the telemetry problems that the run found. |
| `prove policy FILE` | Checks a telemetry policy file, and the installed version of each library it approves. |
| `prove verify RUN` | Checks the evidence, the outputs, the committed bundle, and the experiment that the run names, at its pin. It takes `--config`, `--tenant`, `--bundle`, `--require-bundle` and `--node-cache`, as `provr verify` does. |
| `prove mlflow [RUN] [--experiment URI]` | Copies one sealed run or batch-copies all completed, verified non-DAG runs of an experiment into MLflow under the policy (`--level names\|usage\|bodies`, `--policy FILE`, `--json`). |
| `prove ui` | Opens MLflow's viewer on the `sqlite` store's own file, on 127.0.0.1. It takes `--port`. |
| `prove assess add TARGET_ID --name METRIC --value VALUE` | Records an assessment on a run or span in SQLite (`--target-kind`, `--rationale`, `--source`, `--created-by`, `--scale-min`, `--scale-max`, `--rubric`, `--json`). |
| `prove assess list` | Lists assessments from SQLite (`--run`, `--target-kind`, `--target-id`, `--name`, `--source`, `--experiment`, `--json`). |
| `prove assess delete ID` | Deletes one assessment by ID from SQLite (`--json`). |
| `prove pairwise add RUN_A RUN_B --winner OUTCOME --question KEY` | Records a blind pairwise vote (`a`, `b`, `tie` or `both_bad`) in SQLite (`--experiment`, `--rationale`, `--created-by`, `--json`). |
| `prove pairwise list` | Lists pairwise votes from SQLite (`--experiment`, `--question`, `--run`, `--json`). |
| `prove elo` | Computes chronological Elo ratings from pairwise votes (`--experiment`, `--group-by agent\|model\|run`, `--json`). |
| `prove summary` | Summarizes run counts, tokens, USD cost, cache savings, latency percentiles and Cohen's kappa (`--org`, `--domain`, `--env`, `--project`/`--app`, `--experiment`, `--actor`, `--json`). |
| `prove leaderboard` | Ranks agents, models or runs by composite score, Elo rating and cost, excluding `run_kind='dag'` coordinator runs (`--experiment`, `--project`/`--app`, `--group-by agent\|model\|run`, `--json`). |
| `prove progression --experiment URI` | Groups run metrics, mean scores, pass rates (score at least 0.5) and human-vs-judge Cohen's kappa across `experiment_pin` versions (`--metric NAME`, `--json`). |
| `prove answer promote RUN ANSWER_URI --config CFG` | Promotes a run's `output/response.txt` to an unpinned `answer://` URI and commits it on stores that support commits (`-m`, `--tenant`, `--json`). |
| `prove filter list\|save\|delete --experiment URI --config CFG` | Lists, saves (`--file PATH` or `--filters JSON`, `--description`, `--created-by`) and deletes saved filter YAML presets under `<experiment>/saved_filters/` (`-m`, `--tenant`, `--json`). |

**Store and cache resolution.** `--store URI` chooses the store before the command (and after subcommands that accept it), as in `prove --store sqlite:///evidence.db runs`. Without `--store`, `prove` checks `PROVEVI_STORE`. When neither is set, `prove` uses the `file` store under the runs root. Pass `--node-cache DIR` before the command (or after `verify`) to use a lock-free `NodeBlobCache` for catalog reads.

The file store has no index of runs. Filtering `runs`, querying `experiments` or `experiment show` without `--config`, and running `experiment compare`, `agents`, `agent` or `access` need a `sqlite` store. So do `assess`, `pairwise`, `elo`, `summary`, `leaderboard`, `progression` and batch `mlflow --experiment`. `project` and `app` read and write provcat configuration via `--config` (or `PROVCAT_CONFIG`).

**Combinable run filters and catalog discovery.** All filter flags on `prove runs` intersect in SQLite. Pass `--config` to `prove experiments` or `prove experiment show` to discover zero-run `experiment.yaml` folders in the catalog alongside SQLite records. `prove experiments --config` works even with the file store.

**App pin updates and start forms.** Creating a new app with `prove app write` derives its owning `project://` from the 5-segment `app://` URI and requires `--name`, while updates keep omitted fields. `prove app write` validates and stores start forms (at most 64 KiB per file) from `--input-schema PATH` (a JSON or YAML Draft 2020-12 schema object) or `--ui-doc PATH` (constrained Markdown). Pass `--clear-input-schema` or `--clear-ui-doc` to remove one. Passing `--input-schema` with `--clear-input-schema`, or `--ui-doc` with `--clear-ui-doc`, fails. Passing `--update-pin` with `--config` (or `PROVCAT_CONFIG`) resolves the latest folder-level pin of `--profile` (or the existing `profile_uri`) through `read_profile_chain` and stores it in `profile_pin`.

**Replay ceilings and bundle fallbacks.** `prove replay` defaults to `names` when neither `--level` nor a policy is given, and refuses a `--level` higher than the policy's live viewer ceiling. `prove outputs` and `prove payloads` read from the local run folder first and fall back to the committed `pinned_bundle` when `--config` is given. `prove answer promote` prefers the committed `pinned_bundle` first and falls back to the local output folder.

`RUN` is a run ID under the runs root, or the path of a run folder. With a `sqlite` store, a run ID that is not under the runs root is found at the folder that the store records. `show` reads the events from the store when the run is in it. A run ID that names a link under the runs root is refused, so a link cannot pass off one run as another. The runs root is the same as provrun's. It is `--runs`, or else `PROVRUN_RUNS`, or else `$XDG_DATA_HOME/provrun/runs`, or else `~/.local/share/provrun/runs`.

`provr verify` calls the same code, so the two commands give the same answer.

The repository holds a run that provrun wrote before provevi existed, in `packages/provevi/tests/data`. `prove` reads and verifies it:

```
$ uv run prove --runs packages/provevi/tests/data runs
run-20261031T182026Z-f9c3b25f

$ uv run prove --runs packages/provevi/tests/data verify run-20261031T182026Z-f9c3b25f
run-20261031T182026Z-f9c3b25f: the evidence and the outputs verify; no committed bundle to compare with

$ uv run prove --runs packages/provevi/tests/data verify run-20261031T182026Z-f9c3b25f --require-bundle
prove: no committed bundle to compare with, and a bundle is required
```

`prove show` prints one line for each event, with its sequence number, time, type, component, references and data. The two lines below are cut short at the right:

```
$ uv run prove --runs packages/provevi/tests/data show run-20261031T182026Z-f9c3b25f
   0 2026-10-31T18:20:26.242767Z run_created              RunContext               run://acme/demo/dev/run-20261031T182026Z-f9c3b25f {"agent": "q", ...
   ...
   6 2026-10-31T18:20:35.505766Z run_completed            RunContext               run://acme/demo/dev/run-20261031T182026Z-f9c3b25f {}
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | The command worked, and the run verifies. |
| 1 | The run does not verify, or there is no such run, or the catalog cannot be opened. Also a copy in MLflow that the policy does not approve, or that MLflow cannot take. Also a telemetry policy that cannot be read, or an approved library at a version that the policy does not name. Also a store URI that names no store, a store file that cannot be opened or was changed, and a question that the file store cannot answer. |
| 2 | `prove show` or `prove telemetry` cannot read the events, or met a line that is not an event. Also a command line that argparse rejects. |

## Errors

Every error that provevi raises on purpose is a `ProveviError`. `RunNotFound` is also a `LookupError`. provrun's own `EvidenceError` and `RunNotFound` are subclasses of provevi's, so code that catches provevi's errors also catches provrun's.
