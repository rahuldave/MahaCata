# System Nouns, URI Grammars, Resolution, and Local Folder Commits

This specification locks down the canonical nouns, URI grammars, storage homes, resolution chains, and store drivers across `provcat`, `provevi`, `provrun`, and `provui`.

## 1. Hierarchy and Ownership Invariants

One tree governs every execution and artifact in MahaCata:

```
Project  (project://org/domain/env/project)                    [provcat YAML/etcd: projects:]
 ├── Apps        (app://org/domain/env/project/app_name)       [provcat YAML/etcd: apps:]
 │    └── references 1+ Experiments inside the same project (default_experiment, canary_experiments, experiments)
 └── Experiments (experiment://org/domain/env/project/exp_name)[catalog folder: experiment.yaml]
      └── Runs   (run://org/domain/env/project/experiment/run_id) [evidence.db + catalog run bundle]
```

Five strict invariants hold across all packages:

1. **Every project is 4 segments.** The URI is `project://org/domain/env/project` (`authority=org`, `segments=(domain, env, project)`). Projects live only in `provcat` config (`projects:` in YAML or etcd, tenant-isolated on `org`).
2. **Every app is 5 segments and lives in catalog config.** The URI is `app://org/domain/env/project/app_name` (`authority=org`, `segments=(domain, env, project, app_name)`). Apps live only in `provcat` config (`apps:` in YAML or etcd, tenant-isolated on `org`). SQLite does not maintain a separate `provevi_apps` registry table.
3. **Every app belongs to one project and links to project experiments.** Its owning project is structurally `project://org/domain/env/project`. `app_name` cannot collide with reserved UI tabs (`overview`, `apps`, `runs`, `profile`, `prompts`, `skills`, `answers`, `permissions`). Its `default_experiment`, `canary_experiments`, and `experiments` must belong to `project://org/domain/env/project`.
4. **Every experiment is 5 segments and belongs to one project.** The URI is `experiment://org/domain/env/project/exp_name` (`authority=org`, `segments=(domain, env, project, exp_name)`). Its owning project is structurally `project://org/domain/env/project`, recorded in `experiment.yaml` as `project:`. Standalone project-less experiments are retired.
5. **Every run belongs to an experiment (and therefore a project).** `provrun` resolves the run's experiment in strict order:
   - Explicit `experiment` (`experiment://org/domain/env/project/exp_name`) derives `project` and verifies consistency with any supplied `project` or `app`.
   - Else explicit `app` (`app://org/domain/env/project/app_name`) reads `app` from catalog config (`read_app`) and uses `app.default_experiment`, falling back to `project.default_experiment`.
   - Else explicit `project` (`project://org/domain/env/project`) reads `project` from catalog config (`read_project`) and uses `project.default_experiment`.
   - Else (singleton or quick run with neither `experiment`, `app`, nor `project`) resolves the default project `project://{org}/{domain}/{env}/default` (using its `default_experiment` when configured) or `experiment://{org}/{domain}/{env}/default/default`. If no committed experiment exists at that URI, the run fails with `RunSettingError`.

## 2. Complete Logical URI Grammar and Storage Map

| Noun | Logical URI Grammar | Segments | Storage Home | Resolution Example | Writers / Readers |
|---|---|---|---|---|---|
| Project | `project://org/domain/env/project` | 4 | `provcat` config (`projects:` in YAML/etcd) | Config lookup (no physical store path) | `prove projects`, `provu` `/projects` |
| App | `app://org/domain/env/project/app_name` | 5 | `provcat` config (`apps:` in YAML/etcd) | Config lookup (no physical store path) | `prove apps`, `provu` `/apps` |
| Experiment | `experiment://org/domain/env/project/exp_name` | 5 | Catalog folder (`experiment.yaml`) | `local:///experiments/{org}/{domain}/{env}/{project}/{exp_name}` or `lakefs-{org}://...` | `prove experiments`, `provr`, `provu` `/experiments` |
| Run bundle | `run://org/domain/env/project/experiment/run_id` | 6 | Catalog folder (`evidence/`, `output/`) + `evidence.db` | `local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}` or `s3-{org}://...` | `provr` writes; `prove`, `provu` read |
| Execution | `exec-<UTC>-<hex8>` (ID, not URI) | — | `executions.db` (`ExecutionStore`) | Host SQLite row (never mounted in runs) | `provr executions`, `provu` `/api/v1/executions` |
| Data file/folder | `data://org/domain/env/<path>` | 3+ | Catalog store (file/S3/GCS/Az/lakeFS) | `local:///data/{org}/{domain}/{env}/{path}` | `provc`, `provr` inputs |
| Table dataset | `data+table://org/domain/env/family/name` | 5 | Catalog store (lakeFS or bucket) | `lakefs-{org}://{org}-data-{domain}/{ref}/tables/{family}/{name}` | `provc`, `provr` inputs |
| Files tree | `files://org/project/<path>` | 2+ | Catalog store (bucket with branch prefixes) | `s3-{org}://{org}-{project}/{ref}/{path}` | `provc`, `provu` `/data` |
| Model manifest | `model://org/domain/env/provider/name` | 5 | Catalog folder (`model.yaml`) | `local:///models/{org}/{domain}/{env}/{provider}/{name}` | `provr models`, `provu` `/models` |
| Agent manifest | `agent://org/domain/env/name` | 4 | Catalog folder (`agent.yaml`) | `local:///agents/{org}/{domain}/{env}/{name}` | `provr agents`, `provu` `/agents` |
| Prompt asset | `prompt://org/domain/env/project/<path>` | 5+ | Catalog file/folder | `local:///prompts/{org}/{domain}/{env}/{project}/{path}` | `provc`, `provu` `/prompts` |
| Skill bundle | `skill://org/domain/env/project/<name>` | 5+ | Catalog folder (`SKILL.md` + files) | `local:///skills/{org}/{domain}/{env}/{project}/{name}` | `provr` `/skills`, `provu` `/skills` |
| Reference answer | `answer://org/domain/env/project/<path>` | 5+ | Catalog file | `local:///answers/{org}/{domain}/{env}/{project}/{path}` | `provr judge`, `provu` `/answers` |
| Governance profile | `profile://org/domain/env/name` | 4 | Catalog folder (`profile.yaml`) | `local:///profiles/{org}/{domain}/{env}/{name}` | `prove profiles`, `provr`, `provu` `/profiles` |
| Code repo path | `code://org/repo/env/<path>` | 3+ | GitHub / Hugging Face (read-only) | `github://{org}/{repo}/{path}?at=branch:{env}` | `provc`, `provr` inputs |
| MCP endpoint (planned) | `mcp://org/domain/env/name` | 4 | Catalog folder (`mcp.yaml`) | Planned in Stage (a) | `provcat`, `provrun` |

## 3. Physical Store Drivers and Versioning

| Driver | Store URI Form | Auth / Config | Commits & Pins | Notes |
|---|---|---|---|---|
| `file` (rooted) | `<store>:///rel/path` | `root: /dir` (`versioned: true` default) | `?at=commit:<sha256>` via `<root>/.provcat/` | Ideal for local `dev` with zero S3/lakeFS |
| `file` (unrooted) | `file:///abs/path` | No `root:` (or `versioned: false`) | None (no `?at=`) | Blocked in `provui` and non-`dev` runs |
| `s3` | `s3://bucket/key` or `<store>://bucket/key` | AWS profile/env + optional `endpoint_url` | `?at=version:` & `?at=commit:` via `.provcat/` | Works with AWS S3, MinIO, moto |
| `gcs` | `gs://bucket/key` | ADC / service account | `?at=version:` & `?at=commit:` via `.provcat/` | Bucket versioning required for pins |
| `az` | `az://container/blob` | Azure credentials / account URL | `?at=version:` & `?at=commit:` via `.provcat/` | Blob versioning required for pins |
| `lakefs` | `lakefs://repo/ref/path` | S3 gateway + REST API credentials | `?at=branch:`, `tag:`, `commit:`, `ts:` | Native Git-like commits and branches |
| `github` | `github://owner/repo/path` | `GITHUB_TOKEN` / `GH_TOKEN` / `gh auth` | `?at=branch:`, `tag:`, `commit:`, `ts:` | Read-only code driver |
| `hf` | `hf://models|datasets|spaces/owner/repo/path` | `HF_TOKEN` / `hf auth` | `?at=branch:`, `tag:`, `commit:` | Read-only Hub driver |
| SQLite store | `sqlite:///path/evidence.db` | Local file path | Immutable append-only evidence rows | Holds runs, events, payloads, evals (no `provevi_apps`) |

## 4. Rooted `file` Store Folder Commits (`LocalStore`)

A `LocalStore` (`driver: file`) with `root:` configured and `versioned: true` (the default when `root:` is set) implements content-addressed folder commits under `<root>/.provcat/`:

- **Blob store:** `<root>/.provcat/objects/<sha256>` stores immutable copies of committed file bytes (written atomically via temp file + `os.replace`, chmod `0444` or read-only).
- **Commit objects:** `<root>/.provcat/commits/<commit_id>.json` uses the same `provcat-commit/1` JSON schema as `ObjectStore` (`format`, `prefix`, `parent`, `message`, `time`, `files: {rel_path: {version: sha256, size: int}}`). `commit_id` is the SHA-256 hex digest of the canonical commit JSON bytes.
- **Commit log:** `<root>/.provcat/log/<sha256(prefix)>/<10**15 - seq>` stores the commit ID using exclusive creation (`O_CREAT | O_EXCL`) so concurrent commits serialize cleanly and `log()` lists newest commits first.
- **Reads at `?at=commit:<id>`:** `stat`, `list`, `fetch`, `read`, `pin`, and `log` resolve files from the commit manifest and `<root>/.provcat/objects/<sha256>`, never reading mutable working-tree files. `.provcat/` is hidden from working-tree `list` and `discover_manifest_folders`.
- **Unrooted `file:///` and `versioned: false`.** Both refuse `?at=` selectors and raise `StoreError` on `commit()` and `log()`, keeping bare host filesystem paths untouched.

## 5. Config Schema for `projects:` and `apps:`

In `provcat` YAML and etcd (`SECTIONS` and `TENANT_SECTIONS`):

- **`projects:`** keys are 4-segment `project://org/domain/env/project` URIs (tenant-scoped to `org`, no `?at=`, no `${...}` in tenant blocks).
- **`apps:`** keys are 5-segment `app://org/domain/env/project/app_name` URIs (tenant-scoped to `org`, no `?at=`, no `${...}` in tenant blocks). Reserved `app_name` values (`overview`, `apps`, `runs`, `profile`, `prompts`, `skills`, `answers`, `permissions`) are rejected.
- **`provevi.apps`** provides `AppManifest`, `AppRecord`, `list_apps`, `read_app`, `write_app`, `delete_app`, and `project_of_app` directly over `provcat` config (mirroring `provevi.projects`).
- **`SqliteStore`** removes `provevi_apps` (bumping `SCHEMA_VERSION` to `7`). `provevi_runs.app_uri` stays as the 5-segment `app://` URI recorded on runs so `runs_of_app(uri)` continues querying run history cleanly.
