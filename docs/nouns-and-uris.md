---
title: Nouns, URIs, and resolution
---

MahaCata organizes every workspace around one hierarchy of nouns and logical URIs. This page defines the URI prefix segments, lists every logical URI, explains how `provcat` resolves each one to a physical store, and notes which drivers support commits and pins.

## Core URI segments (`org`, `domain`, `env`)

Every workspace URI starts with three prefix segments, `<scheme>://<org>/<domain>/<env>/...`.

- **`org` (the tenant):** The top-level organizational isolation boundary (such as `acme` or `globex`). In `provcat.yaml` or etcd, each tenant has its own `tenants.<org>` block holding its own stores, credentials, stages, `projects:`, and `apps:`. Opening a catalog for `--tenant acme` (or signing in as an `acme` user in `provui`) hides every other tenant and the `admin:` block, and enforces `tenant: org` on every scheme so a tenant cannot resolve another tenant's URIs.
- **`domain`:** The sub-namespace inside the tenant. A domain can be a **business area** (`finance`, `risk`, `shared`), a **team** (`platform`, `ml`), or an **individual person** (`alice`). MahaCata uses `domain` consistently across every URI scheme, `run.yaml`, and `evidence.db`.
- **`env`:** The lifecycle environment (`dev`, `staging`, `prod`). `dev` defaults `provrun` to `lenient` evidence mode; every other environment defaults to `strict`.

## The workspace hierarchy

Every run belongs to an experiment, and every experiment and user-facing app belongs to a project:

```
Project  (project://org/domain/env/project)                               [provcat YAML/etcd: projects:]
 ├── Apps        (app://org/domain/env/project/app_name)                  [provcat YAML/etcd: apps:]
 │    └── 1+ experiments inside that project (default_experiment, canary_experiments, experiments)
 └── Experiments (experiment://org/domain/env/project/exp_name)           [catalog folder: experiment.yaml]
      └── Runs   (run://org/domain/env/project/experiment/run_id)         [evidence.db + catalog run bundle]
```

Five rules keep the hierarchy consistent across CLIs, Python APIs, and the web UI:

1. **Projects are 4 segments.** Each project uses `project://org/domain/env/project` and lives in `provcat` config (`projects:` in YAML or etcd).
2. **Apps are 5 segments.** Each app uses `app://org/domain/env/project/app_name` and lives in `provcat` config (`apps:` in YAML or etcd). The first four segments name the owning project.
3. **Experiments are 5 segments.** Each experiment uses `experiment://org/domain/env/project/exp_name` and lives as a versioned catalog folder holding `experiment.yaml`. Every `experiment.yaml` declares `project: project://org/domain/env/project`.
4. **Runs are 6 segments and always belong to an experiment.** `provrun` resolves the experiment from explicit `experiment`, else `app.default_experiment`, else `project.default_experiment`, else `experiment://org/domain/env/default/default` when configured. A committed run bundle uses `run://org/domain/env/project/experiment/<run_id>` (derived from the resolved experiment's segments), keeping run artifacts separate from the `experiment://` folder so experiment commits stay clean while prefix permissions and storage partition cleanly by project and experiment.
5. **Evidence stays separate from configuration.** `evidence.db` (`SqliteStore`) stores only runs, events, payloads, assessments, and pairwise votes. `executions.db` (`ExecutionStore`) tracks local or remote execution handles.

## Logical URIs in MahaCata

| Noun | Logical URI grammar | Segments | Where it lives | Typical physical resolution | Driver(s) |
|---|---|---|---|---|---|
| Project | `project://org/domain/env/project` | 4 | `provcat` config (`projects:`) | Config mapping in YAML or etcd | Config (`YamlConfig`, `EtcdConfig`) |
| App | `app://org/domain/env/project/app_name` | 5 | `provcat` config (`apps:`) | Config mapping in YAML or etcd | Config (`YamlConfig`, `EtcdConfig`) |
| Experiment | `experiment://org/domain/env/project/exp_name` | 5 | Catalog folder (`experiment.yaml`) | `local:///experiments/{org}/{domain}/{env}/{project}/{exp_name}` or `lakefs-{org}://{org}-ml-{project}/{env}/{domain}/experiments/{exp_name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Run bundle | `run://org/domain/env/project/experiment/run_id` | 6 | Catalog folder (`evidence/`, `output/`) | `local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}` or `lakefs-{org}://{org}-ml-{project}/{env}/{domain}/runs/{experiment}/{run_id}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Data file/folder | `data://org/domain/env/<path>` | 3+ | Catalog store | `local:///data/{org}/{domain}/{env}/{path}` or `s3-{org}://...` | `file`, `s3`, `gcs`, `az`, `lakefs` |
| Table dataset | `data+table://org/domain/env/family/name` | 5 | Catalog store | `lakefs-{org}://{org}-data-{domain}/{ref}/tables/{family}/{name}` | `lakefs`, `s3`, `gcs`, `az` |
| Files tree | `files://org/project/<path>` | 2+ | Catalog bucket | `s3-{org}://{org}-{project}/{ref}/{path}` | `s3`, `gcs`, `az`, `file` |
| Model manifest | `model://org/domain/env/provider/name` | 5 | Catalog folder (`model.yaml`) | `local:///models/{org}/{domain}/{env}/{provider}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Agent manifest | `agent://org/domain/env/name` | 4 | Catalog folder (`agent.yaml`) | `local:///agents/{org}/{domain}/{env}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Prompt asset | `prompt://org/domain/env/project/<path>` | 5+ | Catalog file or folder | `local:///prompts/{org}/{domain}/{env}/{project}/{path}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Skill bundle | `skill://org/domain/env/project/<name>` | 5+ | Catalog folder (`SKILL.md` + files) | `local:///skills/{org}/{domain}/{env}/{project}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Reference answer | `answer://org/domain/env/project/<path>` | 5+ | Catalog file | `local:///answers/{org}/{domain}/{env}/{project}/{path}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Governance profile | `profile://org/domain/env/name` | 4 | Catalog folder (`profile.yaml`) | `local:///profiles/{org}/{domain}/{env}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| MCP service | `mcp://org/domain/env/name` | 4 | Catalog folder (`mcp.yaml`) | `local:///mcps/{org}/{domain}/{env}/{name}` or `lakefs-{org}://{org}-ml-{domain}/{env}/mcps/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Code package | `code+pkg://org/domain/env/name` | 4 | Catalog folder (`code.yaml`) | `local:///code/{org}/{domain}/{env}/{name}` or `lakefs-{org}://{org}-ml-{domain}/{env}/code/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Container image (own) | `image://org/domain/env/name` | 4 | Catalog folder (`image.yaml`) | `local:///images/{org}/{domain}/{env}/{name}` or `lakefs-{org}://{org}-ml-{domain}/{env}/images/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Container image (external) | `image://org/domain/env/ext/<registry>/<repo...>/<tag>` | 7+ | Catalog folder (`image.yaml`) | `local:///images/{org}/{domain}/{env}/ext/...` or `lakefs-{org}://{org}-ml-{domain}/{env}/images/ext/...` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Code path | `code://org/repo/env/<path>` | 3+ | Remote Git / Hub repo | `github://{org}/{repo}/{path}?at=branch:{env}` or `hf://models/...` | `github`, `hf` (read-only) |

Two operational identifiers are not catalog URIs:

- **Run ID (`run-YYYYMMDDTHHMMSSZ-<hex8>`):** identifies one sealed or active run in `evidence.db` and `runs/<run_id>/`. When committed to the catalog, its bundle URI is `run://org/domain/env/project/experiment/<run_id>?at=commit:<sha256>`.
- **Execution ID (`exec-YYYYMMDDTHHMMSSZ-<hex8>`):** identifies one orchestrated launch (single run, sweep, judge, tour, or MLflow copy) in `executions.db`.

## How resolution works

When you pass a logical URI to `provc`, `prove`, `provr`, or `provui`, `provcat` resolves it in four steps:

1. **Tenant check:** If the catalog is open for a tenant (`--tenant acme`), `TemplateResolver` verifies the URI's tenant segment (`org`) matches that tenant.
2. **Entry override:** `provcat` checks `entries:` for the longest matching prefix. Entries can redirect a subtree to another driver (for example, sending model weights under `code://...` to `hf://`).
3. **Scheme template:** Otherwise, `provcat` fills in `schemes.<scheme>.target` using the URI's named `parts`, optional `rest`, and default `ref` (often `{env}`).
4. **Selector resolution:** If the URI carries `?at=stage:NAME`, `provcat` replaces it with the selector from `stages:`. The resulting physical URI and selector go to the target store driver.

Run `provc resolve URI` to print every resolution step for any logical URI in your configuration.

## Physical store drivers

| Driver | Built-in or named URI | Commits and pins | Auth / configuration | Typical use |
|---|---|---|---|---|
| `file` (rooted) | `<store>:///rel/path` | `?at=commit:<sha256>` via `<root>/.provcat/` | `root: /path` (`versioned: true` default) | Local `dev` workspaces with real versioned commits and zero external servers |
| `file` (unrooted) | `file:///abs/path` | None (refuses `?at=`) | None (or `versioned: false`) | Local quick tests; blocked in `provui` and non-`dev` runs |
| `s3` | `s3://bucket/key` or `<store>://bucket/key` | `?at=version:` and `?at=commit:` via `.provcat/` | AWS profile/env, optional `endpoint_url` | AWS S3, MinIO, or local moto |
| `gcs` | `gs://bucket/key` | `?at=version:` and `?at=commit:` via `.provcat/` | Google ADC / credentials | Versioned GCS buckets |
| `az` | `az://container/blob` | `?at=version:` and `?at=commit:` via `.provcat/` | Azure credentials / account URL | Versioned Azure Blob containers |
| `lakefs` | `lakefs://repo/ref/path` | `?at=branch:`, `tag:`, `commit:`, `ts:` | S3 gateway + lakeFS REST API keys | Multi-tenant versioned data and ML repos |
| `github` | `github://owner/repo/path` | `?at=branch:`, `tag:`, `commit:`, `ts:` | `GITHUB_TOKEN` / `GH_TOKEN` / `gh auth` | Read-only source code |
| `hf` | `hf://models\|datasets\|spaces/owner/repo/path` | `?at=branch:`, `tag:`, `commit:`, `ts:` | `HF_TOKEN` / `hf auth` | Read-only Hub weights and datasets |
| SQLite store | `sqlite:///path/evidence.db` | Append-only hash-chained rows | Local SQLite path | Evidence index and evaluation store (`prove`, `provr`, `provui`) |

## Selectors (`?at=...`)

| Selector | Meaning | Supported drivers |
|---|---|---|
| `?at=commit:<id>` | Immutable folder snapshot at one commit ID | `file` (rooted), `s3`, `gcs`, `az`, `lakefs`, `github`, `hf` |
| `?at=version:<id>` | Immutable object version ID of one file | `s3`, `gcs`, `az` |
| `?at=branch:<name>` | Moving branch head | `lakefs`, `github`, `hf`, bucket schemes with `{ref}` |
| `?at=tag:<name>` | Named immutable tag | `lakefs`, `github`, `hf` |
| `?at=stage:<name>` | Movable commit alias defined in `stages:` (for example `active`, `canary`, or `production`) | Any logical scheme via `provcat` resolver |
| `?at=ts:<iso8601>` | Commit at or before a UTC timestamp | `lakefs`, `github`, `hf` |
| `?at=sha256:<hex>` | Committed `image.yaml` matching a 64-character lowercase SHA-256 OCI digest | `image://` via `provcat.read_image()` |

### How `env`, `commit:`, and `stage:` differ

The `env` segment in a URI path and the `?at=stage:` selector have different roles:

- **`env` (`dev`, `staging`, `prod`) is the storage and governance boundary.** On `lakefs` and `github`, `env` picks the branch. On `env`-scoped bucket and rooted `file` stores, `env` picks the folder prefix. Writes in `dev` stay isolated from `prod`. A `prod` profile blocks cross-environment reads through `ProfilePolicy` allowlists (`allowed_models`, `allowed_code_uris`, `allowed_mcp_servers`, and `allowed_cross_env_mcps`) and model `allowed_envs` rules. A read with no `?at=` selector returns the current tip of that environment, which advances on each commit.
- **`?at=commit:<id>` is one immutable snapshot inside that environment.** Once committed, a `commit:` pin never moves. Every run records resolved `commit:` pins in `evidence.db` so past runs stay reproducible.
- **`?at=stage:<name>` is a movable release pointer inside one URI.** Even inside `prod`, an asset accumulates many commits over time. Entries under `stages:` in `provcat.yaml` or etcd let you label a selector inside that URI (typically a `commit:`) by rollout role, for example `active`, `canary`, and `rollback`:

```yaml
stages:
  "data+table://acme/shared/prod/agreements/qa_outputs":
    active: "commit:b8a2f9c"
    canary: "commit:d4e5f6a"
    rollback: "commit:91c0ab2"
```

When a run reads `?at=stage:active`, `provcat` resolves that stage to `commit:b8a2f9c` and records the immutable `commit:` in evidence. Some older `provcat` examples name a stage `stage:production` on a `.../prod/...` URI. In those examples, `prod` is the environment and `production` is only the stage alias that points to one commit inside `prod`. On `image://` URIs, `?at=sha256:<hex>` adds a fourth selector that picks the committed `image.yaml` matching one immutable OCI image digest; see [Cataloged container images](images.md#how-env-commit-stage-and-sha256-differ).
