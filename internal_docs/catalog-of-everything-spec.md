---
title: Catalog of everything, fsspec folders and compliance pinning specification
---

This specification defines how MahaCata addresses every artifact, prompt, model, agent, experiment and run through `provcat` logical URIs and `fsspec`. It stops `provrun`, `provevi` and `provui` from assuming local folders, and it requires pinned mappings on every executed run for compliance.

It works alongside [the unified web UI specification](ui-spec.md), [the evaluation workbench specification](eval-workbench-spec.md), [the provcat design](../docs/design.md) and [the access notes](../docs/access-notes.md).

## Where local folders and bare names remain

MahaCata still mixes logical URIs with local folder paths in three places:

1. **Run inputs and outputs fall back to local directories.** `provui.eval_api`, `provui.evidence_api`, `provui.noun_api` and `provui.worker` read `output/response.txt` and `evidence/` from a local `--runs-root` folder. If a run bundle lives only in S3, GCS, Azure Blob or lakeFS, those code paths fail or lose provenance.
2. **Models, agents, prompts, skills and reference answers lack catalog URI schemes.** `provrun` takes raw model strings such as `openai/gpt-4o-mini` and bare agent names. Teams cannot register an Azure AI Foundry deployment, an AWS Bedrock ARN or a pinned prompt tree as a versioned catalog object with tenant policy and cost metadata.
3. **`CatalogFileSystem` (`provcat.fs`) covers single files well, but lacks folder commits and recursive folder transfers.** `cat.fs()` cannot register bare `data://` because `fsspec` already owns `data`. Multi-file writes inside `with fs.transaction:` upload objects one by one and create no folder commit. Local `file` stores remain unversioned, so versioned local workspaces need a local lakeFS server over a filesystem blockstore (or local S3).

## Terms

| Term | Meaning |
|---|---|
| logical URI | A scheme-based catalog address such as `dataset://acme/eval/dev/filing.txt` that `provcat` resolves to a physical store. |
| pinned URI | A logical URI with an immutable selector, either `?at=commit:<sha256>` for a folder snapshot or `?at=version:<id>` for a single object version. |
| keyspace extension | Simulating nested folders over flat object-store keys (`a/b/c.txt`) by using `/` prefixes and a reserved `.provcat/` metadata prefix. |
| model registration | A versioned catalog YAML document under `model://` that binds a logical model name to a provider, endpoint, pinned snapshot ID, pricing and policy. |
| agent registration | A versioned catalog YAML document under `agent://` that binds an agent name to pinned `model://`, `prompt://`, `skill://` and tool settings. |
| scratch folder | A local temporary directory used while a process stages inputs or streams a live run. It is not the system of record after a run seals. |

## Catalog URI model for every noun

Every domain noun in MahaCata gets a logical URI scheme. Each scheme avoids names that `fsspec` already registers (`file`, `memory`, `s3`, `gcs`, `abfs`, `http`, `https`, `github`, `hf`, `data`), so `cat.fs()` can register every logical scheme.

| Noun | Logical URI pattern | Backing implementation (in YAML or `etcd`) | Purpose |
|---|---|---|---|
| Data | `dataset://org/domain/env/path...` (or bare `data://`) | Folder, Delta table, LanceDB, Parquet tree or future SQL/vector database | Abstract dataset or corpus whose physical target can change in YAML or `etcd` without changing the logical URI. |
| Prompts and rubrics | `prompt://org/domain/env/kind/name` | UTF-8 Markdown or text, plus `includes/` | System prompts, user prompts, judge prompts and grading rubrics (project-scoped, experiment-scoped or shared). |
| Reference answers | `answer://org/domain/env/project/question/doc` | UTF-8 Markdown or JSON | Gold answers used by human graders and reference-aware judges. |
| Skills | `skill://org/domain/env/name/path...` | Folder (`SKILL.md` and helper files) | Reusable instructions and scripts staged for agentic setups. |
| Models | `model://org/domain/env/provider/name` | YAML manifest (`model.yaml`) | Registered LLM endpoints, pinned snapshots, pricing and tenant rules. |
| Agents | `agent://org/domain/env/name` | YAML manifest (`agent.yaml`) | Pinned agent definitions referencing `model://`, `prompt://` and `skill://`. |
| Profiles | `profile://org/domain/env/name` | Inheritable YAML contract (`profile.yaml`) | Base or child governance and runtime contract binding identity, surfaces, authority, hooks, data rules, sandbox and evidence expectations. |
| Experiments | `experiment://org/domain/env/project/name` | Folder (`experiment.yaml`, `sweep.yaml`) | Benchmark configs, question DAGs, criteria, judges and scoring weights. |
| Projects | `project://org/domain/env/name` | Catalog `projects:` config record | Top-level workspace owning default, canary and evaluation experiments, scoped assets and user-facing apps. |
| Apps | `app://org/domain/env/project/app_name` | Catalog `apps:` config record linked to `project://`, `profile://` and project experiments | User-facing, API-driven instantiation of a project that serves an entry UI or API surface under a resolved profile. |
| Runs | `run://org/domain/env/project/experiment/run_id/path...` | Committed folder bundle | Sealed evidence (`evidence/`), pinned `inputs/` manifest and `output/` artifacts. |

Data URIs stay implementation-neutral. Do not encode storage formats (such as Delta, LanceDB or SQL) into logical scheme names; put those implementation targets in YAML or `etcd` mappings instead. A logical dataset name can then move from a folder to a Delta table, LanceDB store or database without changing callers. Because `fsspec` reserves bare `data:`, workspaces that register data schemes with `fsspec` use `dataset://`, while bare `data://` continues to work through `Catalog` methods and `cat.fs(register=False)`.

### Model registration (`model://`)

A `model://` entry stores a small YAML document that separates a logical model name from its serving backend. Local and direct-API runs work immediately. Cloud adapters for AWS Bedrock, Azure AI Foundry and GCP Vertex plug into the same manifest later.

```yaml
uri: model://acme/eval/dev/anthropic/claude-haiku-4-5
provider: anthropic  # anthropic | openai | azure-foundry | aws-bedrock | gcp-vertex | local
pinned_model_id: claude-haiku-4-5-20251001
backend: litellm
endpoint:
  kind: direct  # direct | azure_foundry | bedrock | vertex | openai_compatible
  base_url: null
  region: null
  deployment_name: null
  api_version: null
  credential_ref: env:ANTHROPIC_API_KEY
limits:
  max_context_tokens: 200000
  max_output_tokens: 8192
pricing_usd_per_1m:
  input: 1.00
  cached_input: 0.10
  output: 5.00
policy:
  allowed_envs: [dev, staging, prod]
  data_classification_max: confidential
```

Rules for `model://` entries:

- **No raw secrets in manifests.** `credential_ref` names an environment variable, vault key or cloud identity role. Do not put an API key string in a manifest.
- **Reconciliation with earlier `model://` examples.** Earlier examples in [the provcat design](../docs/design.md) and `provcat.example.yaml` used `model://ORG/DOMAIN/ENV/PROJECT/NAME?at=version:N` for raw ML weight artifacts. Under this specification, `model://org/domain/env/provider/name` registers LLM serving endpoints with `model.yaml` committed as a folder (`?at=commit:<sha256>`), while raw weight checkpoints belong under `dataset://`.
- **Adapter boundary.** `provrun` adds a `ModelResolver` that loads `model://` through `provcat`, verifies `allowed_envs` and pins the manifest commit. It hands backend kwargs to `LiteLLMBackend`, `PydanticAIBackend` or future Bedrock and Azure Foundry adapters.
- **Backward compatibility.** A raw string such as `openai/gpt-4o-mini` remains valid in development mode when the policy lets runs use unregistered models. Compliance mode requires a pinned `model://...?at=commit:<sha256>` URI.

### Agent registration (`agent://`)

An `agent://` manifest pins the full execution settings of an agent:

```yaml
uri: agent://acme/eval/dev/filing-analyst
model: model://acme/eval/dev/anthropic/claude-haiku-4-5?at=commit:<sha256>
system_prompt: prompt://acme/eval/dev/system/analyst.md?at=commit:<sha256>
skills:
  - skill://acme/eval/dev/numerical-verification?at=commit:<sha256>
tools: [grep_file, save_note]
output_schema: null
limits:
  max_steps: 12
  timeout_s: 120
```

### Profile registration and inheritance (`profile://`)

A `profile://` entry stores an inheritable YAML contract (`profile.yaml`) that governs how a project or user-facing app runs, which surfaces it may expose, which `provcat` hooks apply, and what broker, data, sandbox and evidence rules are required. Profiles replace the temporary local `hooks.yaml` proxy configuration ([the access notes](../docs/access-notes.md)) and supply default `org`, `domain` and `env` settings for runs.

```yaml
api_version: mahacata.profile/v0.1
kind: ApplicationProfile
metadata:
  name: revenue-analyst-profile
  display_name: Revenue Analyst Profile
  lifecycle_status: draft  # base_profile | draft | approved | deprecated
  owner:
    business_owner: finance-team
    technical_owner: platform-ml
    security_owner: security-team
    compliance_owner: compliance-team
inheritance:
  parent: profile://acme/platform/prod/enterprise-base?at=commit:<sha256>
  override_policy: additive  # strict | additive | replace_allowed
catalog:
  visibility: catalog_visible  # catalog_visible | restricted | hidden
  required_views: [executive, engineering, compliance, operations]
surfaces:
  allowed_surface_types: [react_app, reviewer_workbench, api, batch, hitl_console]
  default_surface: react_app
  external_facing_allowed: false
users:
  primary_user_groups: [finance-analysts]
  allowed_identity_types: [employee, service_account, system_job]
authority:
  default_level: L1_DRAFT  # L0_RETRIEVE .. L5_AUTONOMOUS_HIGH_IMPACT
  autonomous_actions_allowed: [retrieve, summarize, extract, draft]
  approval_required_for: [source_system_writeback, external_communication]
  prohibited_actions: [unsupervised_external_submission]
access:
  access_broker_required: true
  allowed_access_modes: [mounted_snapshot, pinned_read, api]
  hooks: [provrun.evidence, provrun.broker]
  ambient_credentials_allowed: false
data:
  data_classification: confidential  # public | internal | confidential | restricted
  provenance_required: true
  logical_reference_required: true
sandbox:
  required_by_default: true
  network_policy: deny_by_default
evidence:
  bundle_required: true
```

Inheritance rules for `profile://`:

- **Base, child and resolved views.** A base profile defines organization defaults. A child profile declares `inheritance.parent` and overrides only the fields unique to its project or app. A resolver merges child over parent and emits a resolution report recording whether each field was `inherited`, `overridden`, `narrowed` or `loosened`.
- **Narrowing versus loosening controls.** Narrowing a control (fewer surfaces, lower authority level, stricter network policy) passes automatically. Loosening a control (higher authority level, external-facing surface, disabling sandbox or bundle commits) raises a validation warning and requires explicit approval before production promotion.
- **Entry UI binding.** User-facing apps bind to a pinned `profile://...?at=commit:<sha256>` URI so entry UIs, the broker and `provcat` hooks enforce one immutable contract.

### Projects versus user-facing Apps (`project://` and `app://`)

MahaCata separates a **project** from its user-facing **apps**:

- **Project (`project://org/domain/env/name`).** Stored under `projects:` in `provcat` configuration (YAML or `etcd`). A project owns baseline (`default_experiment`), canary (`canary_experiments`) and evaluation `experiments`, project-scoped `prompts`, `skills` and `answers`, agent classes, and zero or more user-facing apps. Researchers and operators drive project work directly through the CLIs (`provc`, `provr`, `prove`) or through `provui` worker jobs.
- **App (`app://org/domain/env/project/app_name`).** Stored under `apps:` in `provcat` configuration (YAML or `etcd`, tenant-isolated on `org`) under its owning `project://org/domain/env/project`, with optional `profile_uri` / `profile_pin` and associated project experiments (`default_experiment`, `canary_experiments`, `experiments`). An app models a user-facing instantiation of a project (such as a web portal, reviewer workbench, entry UI or API service) with **inversion of control**. External requests arrive at a web server or entry UI, which calls MahaCata's HTTP API entrypoints under the app's resolved profile and shares the same executors exposed on the CLI.

### Run bundles as catalog objects (`run://`)

Every sealed run lives at one committed logical prefix:

- `run://org/domain/env/<project>/<experiment>/<run_id>/evidence/events.jsonl`
- `run://org/domain/env/<project>/<experiment>/<run_id>/evidence/manifest.json`
- `run://org/domain/env/<project>/<experiment>/<run_id>/evidence/payloads/<sha256>`
- `run://org/domain/env/<project>/<experiment>/<run_id>/output/response.txt` (and any structured output files)
- `run://org/domain/env/<project>/<experiment>/<run_id>/inputs/manifest.json` (list of pinned input URIs and SHA-256 digests)

After `run_agent()` seals `evidence/manifest.json`, uploads the folder to `run://org/domain/env/<project>/<experiment>/<run_id>` and commits it, `provevi_runs` stores the unpinned `bundle_uri` beside the committed `pinned_bundle` URI (`?at=commit:<id>`), and `bundle.json` records the commit pin outside `manifest.json`. All readers (`provui.eval_api`, `provui.evidence_api`, `provui.noun_api`, `provui.worker` and `provevi.mlflow_copy`) read run outputs, events and payloads from `pinned_bundle` through `cat.fs()`. They do not expect `--runs-root/<run_id>` on local disk. Local `--runs-root` is only an ephemeral scratch folder during an active run, plus an optional cache fallback for legacy unbundled runs.

## `fsspec` folder contract and store adapters

Project code, importers, UI readers and worker jobs should use `cat.fs()` (`CatalogFileSystem`) whenever they read or write catalog files and folders. Every read and write still runs through `provcat` hooks, tenant checks and the base cache.

### Required `CatalogFileSystem` (`provcat.fs`) additions

`CatalogFileSystem` already implements `info`, `ls`, `expand_path`, `_open`, `rm_file`, `cp_file`, `mkdir`, `makedirs` and `ukey`. To support full folder workflows without calling store internals directly, `provcat.fs` adds five capabilities:

1. **Pinned folder inspection (`pin`, `isdir`, `isfile`, `exists`, `find`, `walk`).**
   - `fs.pin(uri)` returns the pinned URI (`?at=commit:<sha256>` for a folder, `?at=version:<id>` for a file).
   - `fs.ls(folder_uri)`, `fs.find(folder_uri)` and `fs.walk(folder_uri)` preserve the `?at=commit:` selector on every child path they emit, so recursive reads stay pinned to one snapshot.
   - Trailing slashes on folder URIs normalize the same way across all stores.
2. **Recursive folder transfers (`get`, `put`, `copy`, `rm`).**
   - `fs.get(folder_uri, local_dir, recursive=True)` fetches a pinned folder tree into a scratch directory through `Catalog.fetch()` so cache fingerprints and single-flight locks stay active.
   - `fs.put(local_dir, folder_uri, recursive=True)` uploads every file under `local_dir` into the target logical prefix and rejects symlinks or invalid key names (`a//b`, case-folding twins).
   - `fs.rm(folder_uri, recursive=True)` deletes all objects under a branch prefix and rejects deletion on pinned `?at=commit:` or `?at=version:` URIs.
3. **Atomic folder commits (`fs.commit(folder_uri, message)` and transactional commits).**
   - `fs.commit(folder_uri, message)` calls `Catalog.commit()` (which returns the physical commit URI, such as `s3://.../?at=commit:<sha256>` or `lakefs://repo/<commit>/...`) and returns the corresponding pinned logical URI (`?at=commit:<id>`) so callers get one portable URI shape across all stores.
   - `with fs.transaction(commit_folder=folder_uri, message=...):` writes all staged files on clean exit, commits `folder_uri` in one step and sets `txn.committed_uri`. If an error occurs inside the block, it writes no commit.
4. **Adapter keyspace rules across object stores (`s3`, `gcs`, `azure`, `lakefs`).**
   - Every object-store adapter treats `/` as the folder delimiter over a flat keyspace and hides the reserved `.provcat/` prefix from `ls`, `find`, `walk`, `get` and `rm`.
   - Virtual folders appear automatically when any key shares that prefix. Writing `dataset://acme/eval/dev/proj/a.txt` makes `fs.isdir("dataset://acme/eval/dev/proj")` return `True` on S3, GCS, Azure Blob and lakeFS alike.
   - Adapters reject keys containing `.provcat/`, empty segments (`//`), control characters or Windows/macOS case collisions during folder fetches and commits.
   - On versioned buckets (S3, GCS, Azure Blob with versioning), `commit` writes `.provcat/commits/<sha256>.json` and `.provcat/log/<folder_hash>/<10^15 - N>` with the existing two-pass stability check. On lakeFS, `commit` creates a native lakeFS branch commit.
5. **Local stores: unversioned `file` vs local lakeFS over a filesystem blockstore.**
   - `LocalStore` (`driver: file`) stays a plain, unversioned filesystem for local dev fixtures and `lenient` runs. Do not build a custom VCS inside `LocalStore`.
   - Local workspaces that require branches, atomic multi-file commits and compliance pinning use a local `lakefs` server backed by a local filesystem blockstore (or a local versioned S3 emulator such as Moto or MinIO).
   - In `strict` compliance mode, any run that tries to read or commit through an unversioned `file` store fails before execution.

## Compliance invariant: pinned mappings on every run

Every run, sweep cell and judge pass follows four pinning rules:

1. **Pin before read.** Before `run_agent()` stages inputs or loads prompts, skills, agent specs, model specs or experiment specs, it calls `cat.pin()` on every logical URI. It resolves unpinned moving branches (`?at=branch:main` or bare URIs) to concrete `?at=commit:<sha256>` or `?at=version:<id>` URIs before execution starts.
2. **Record every pin in immutable evidence.** The `run_created` event and `access` events record both the requested logical URI and the resolved pinned URI for every dependency (`project`, `app`, `profile`, `experiment`, `agent`, `model`, `prompt`, `skill` and each `input`).
3. **Commit every output bundle.** `run_agent()` seals `evidence/manifest.json` first, then uploads outputs, payloads and sealed evidence under `run://org/domain/env/<project>/<experiment>/<run_id>` through `cat.fs()`. It commits the folder and records the resulting pinned URI in `bundle.json` and `provevi_runs.pinned_bundle` (beside the unpinned `bundle_uri`), keeping `manifest.json` immutable after seal.
4. **Fail closed in strict mode.** In `strict` compliance mode, any unversioned store, unpinned reference or missing bundle commit aborts the run before any model call happens. `verify_run(..., require_bundle=True)` checks that every recorded pin still resolves and matches its SHA-256 digest in `provcat`.

## Scope

### In scope

- Logical URI scheme table and YAML schemas for `model://`, `agent://`, `prompt://`, `skill://`, `answer://` and `run://`.
- `CatalogFileSystem` (`provcat.fs`) folder operations, selector preservation and transactional `commit_folder`.
- Consistent virtual-folder keyspace rules across `s3`, `gcs`, `azure` and `lakefs` (including local lakeFS over a filesystem blockstore), while keeping `LocalStore` (`driver: file`) explicitly unversioned.
- Catalog-first run output and evidence loading across `provrun`, `provevi` and `provui` (removing hard dependence on local `--runs-root`).
- Strict compliance pinning invariant on all runs, sweeps and judge passes.

### Out of scope

- Live cloud credentials or production deployments for AWS Bedrock, Azure AI Foundry or GCP Vertex (their adapters plug into `model://` in a later phase).
- Replacing SQLite `provevi` metadata indexing with a distributed database.

## Acceptance criteria

1. A run executed with `bundle_scheme="run"` stores its inputs manifest, outputs and sealed evidence in `run://...` on S3 or local lakeFS. `provui` displays its prompt, output, spans and verification status when `--runs-root` is empty or absent.
2. External project scripts read and write folders of prompts, inputs, answers and outputs exclusively through `cat.fs()` or `fsspec.open()`. They produce `?at=commit:<sha256>` pinned snapshots on Moto S3 and local lakeFS.
3. `fs.ls`, `fs.find`, `fs.walk`, `fs.get(recursive=True)`, `fs.put(recursive=True)` and `fs.commit` pass a shared contract test suite across `S3Store` (Moto), `GcsStore` (fake-gcs-server), `AzureStore` (Azurite) and `LakefsStore`, plus non-versioned `LocalStore` operations.
4. `model://` and `agent://` manifests resolve through `provcat`, enforce `allowed_envs` and pin their commit IDs into `run_created`. Offline pricing reads from the registered manifest first and falls back to the bundled table.
5. `verify_run(..., require_bundle=True)` verifies a run's sealed bundle directly from its pinned `run://...?at=commit:<sha256>` URI without reading local `--runs-root`.

## Decisions locked in

1. **Local versioning uses lakeFS over a filesystem blockstore (or local S3).** `LocalStore` (`driver: file`) stays a plain unversioned filesystem and is refused in `strict` compliance mode.
2. **Implementation-neutral logical data URIs.** Logical data URIs use neutral names (`dataset://` for `fsspec`, plus bare `data://` through `Catalog` or `cat.fs(register=False)`). Physical formats (folders, Delta, LanceDB and future databases) live strictly in YAML or `etcd` target URLs, never in logical scheme names.
3. **Model registration strictness.** `strict` compliance mode requires a registered pinned `model://` URI, while `lenient` dev mode continues to accept bare model strings.
4. **Live run storage.** Active runs stream events to local scratch and SQLite and commit the immutable `run://` bundle at seal time.
5. **Config store roadmap.** Workspaces start on YAML config now and can move to `etcd://` (for example in a local Docker container) in a later phase for live multi-service config updates.

## References

- [Unified web UI specification](ui-spec.md)
- [Evaluation workbench specification](eval-workbench-spec.md)
- [provcat design](../docs/design.md)
- [provcat access notes](../docs/access-notes.md)
- [provevi design](../docs/provevi-design.md)
- [provrun plan](../docs/provrun-plan.md)
