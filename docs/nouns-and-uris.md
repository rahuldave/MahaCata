---
title: Nouns, URIs, and resolution
---

MahaCata organizes every workspace around one hierarchy of nouns and logical URIs. This page lists every logical URI, how `provcat` resolves it to a physical store, which driver handles it, and where its data lives.

## The workspace hierarchy

Every run belongs to an experiment, and every experiment and user-facing app belongs to a project:

```
Project  (project://org/team/env/project)                    [provcat YAML/etcd: projects:]
 ├── Apps        (app://org/team/env/project/app_name)       [provcat YAML/etcd: apps:]
 │    └── 1+ experiments inside that project (default_experiment, canary_experiments, experiments)
 └── Experiments (experiment://org/team/env/project/exp_name)[catalog folder: experiment.yaml]
      └── Runs   (run://org/domain/env/run_id)               [evidence.db + catalog run bundle]
```

Five rules keep the hierarchy consistent across CLIs, Python APIs, and the web UI:

1. **Projects are 4 segments.** Each project uses `project://org/team/env/project` and lives in `provcat` config (`projects:` in YAML or etcd).
2. **Apps are 5 segments.** Each app uses `app://org/team/env/project/app_name` and lives in `provcat` config (`apps:` in YAML or etcd). The first four segments name the owning project.
3. **Experiments are 5 segments.** Each experiment uses `experiment://org/team/env/project/exp_name` and lives as a versioned catalog folder holding `experiment.yaml`. Every `experiment.yaml` declares `project: project://org/team/env/project`.
4. **Every run belongs to an experiment.** `provrun` resolves the experiment from explicit `experiment`, else `app.default_experiment`, else `project.default_experiment`, else the default experiment `experiment://org/domain/env/default/default` when present.
5. **Evidence stays separate from configuration.** `evidence.db` (`SqliteStore`) stores only runs, events, payloads, assessments, and pairwise votes. `executions.db` (`ExecutionStore`) tracks local or remote execution handles.

## Logical URIs in MahaCata

| Noun | Logical URI grammar | Segments | Where it lives | Typical physical resolution | Driver(s) |
|---|---|---|---|---|---|
| Project | `project://org/team/env/project` | 4 | `provcat` config (`projects:`) | Config mapping in YAML or etcd | Config (`YamlConfig`, `EtcdConfig`) |
| App | `app://org/team/env/project/app_name` | 5 | `provcat` config (`apps:`) | Config mapping in YAML or etcd | Config (`YamlConfig`, `EtcdConfig`) |
| Experiment | `experiment://org/team/env/project/exp_name` | 5 | Catalog folder (`experiment.yaml`) | `local:///experiments/{org}/{team}/{env}/{project}/{exp_name}` or `lakefs-{org}://{org}-ml-{project}/{env}/{team}/experiments/{exp_name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Run bundle | `run://org/domain/env/run_id` | 4 | Catalog folder (`evidence/`, `output/`) | `local:///runs/{org}/{domain}/{env}/{run_id}` or `s3-{org}://{org}-runs/{domain}/{env}/{run_id}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Data file/folder | `data://org/domain/env/<path>` | 3+ | Catalog store | `local:///data/{org}/{domain}/{env}/{path}` or `s3-{org}://...` | `file`, `s3`, `gcs`, `az`, `lakefs` |
| Table dataset | `data+table://org/domain/env/family/name` | 5 | Catalog store | `lakefs-{org}://{org}-data-{domain}/{ref}/tables/{family}/{name}` | `lakefs`, `s3`, `gcs`, `az` |
| Files tree | `files://org/project/<path>` | 2+ | Catalog bucket | `s3-{org}://{org}-{project}/{ref}/{path}` | `s3`, `gcs`, `az`, `file` |
| Model manifest | `model://org/domain/env/provider/name` | 5 | Catalog folder (`model.yaml`) | `local:///models/{org}/{domain}/{env}/{provider}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Agent manifest | `agent://org/domain/env/name` | 4 | Catalog folder (`agent.yaml`) | `local:///agents/{org}/{domain}/{env}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Prompt asset | `prompt://org/team/env/project/<path>` | 5+ | Catalog file or folder | `local:///prompts/{org}/{team}/{env}/{project}/{path}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Skill bundle | `skill://org/team/env/project/<name>` | 5+ | Catalog folder (`SKILL.md` + files) | `local:///skills/{org}/{team}/{env}/{project}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Reference answer | `answer://org/team/env/project/<path>` | 5+ | Catalog file | `local:///answers/{org}/{team}/{env}/{project}/{path}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Governance profile | `profile://org/team/env/name` | 4 | Catalog folder (`profile.yaml`) | `local:///profiles/{org}/{team}/{env}/{name}` | `file` (rooted), `s3`, `gcs`, `az`, `lakefs` |
| Code path | `code://org/repo/env/<path>` | 3+ | Remote Git / Hub repo | `github://{org}/{repo}/{path}?at=branch:{env}` or `hf://models/...` | `github`, `hf` (read-only) |

Two operational identifiers are not catalog URIs:

- **Run ID (`run-YYYYMMDDTHHMMSSZ-<hex8>`):** identifies one sealed or active run in `evidence.db` and `runs/<run_id>/`. When committed to the catalog, its bundle URI is `run://org/domain/env/<run_id>?at=commit:<sha256>`.
- **Execution ID (`exec-YYYYMMDDTHHMMSSZ-<hex8>`):** identifies one orchestrated launch (single run, sweep, judge, tour, or MLflow copy) in `executions.db`.

## How resolution works

When you pass a logical URI to `provc`, `prove`, `provr`, or `provui`, `provcat` resolves it in four steps:

1. **Tenant check:** If the catalog is open for a tenant (`--tenant acme`), `TemplateResolver` verifies the URI's tenant segment (usually `org`) matches that tenant.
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
| `hf` | `hf://models\|datasets\|spaces/owner/repo/path` | `?at=branch:`, `tag:`, `commit:` | `HF_TOKEN` / `hf auth` | Read-only Hub weights and datasets |
| SQLite store | `sqlite:///path/evidence.db` | Append-only hash-chained rows | Local SQLite path | Evidence index and evaluation store (`prove`, `provr`, `provui`) |

## Selectors (`?at=...`)

| Selector | Meaning | Supported drivers |
|---|---|---|
| `?at=commit:<id>` | Immutable folder snapshot at one commit ID | `file` (rooted), `s3`, `gcs`, `az`, `lakefs`, `github`, `hf` |
| `?at=version:<id>` | Immutable object version ID of one file | `s3`, `gcs`, `az` |
| `?at=branch:<name>` | Moving branch head | `lakefs`, `github`, `hf`, bucket schemes with `{ref}` |
| `?at=tag:<name>` | Named immutable tag | `lakefs`, `github`, `hf` |
| `?at=stage:<name>` | Alias defined in `stages:` (for example `production`) | Any logical scheme via `provcat` resolver |
| `?at=ts:<iso8601>` | Commit at or before a UTC timestamp | `lakefs`, `github` |
