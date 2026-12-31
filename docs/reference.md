---
title: provcat reference
---

This page lists the `provc` commands, the forms of a URI, the stores and their options, the configuration and the cache. [What provcat does](provcat-features.md) shows them with examples, [the tour](tour.md) runs them, and [the design](design.md) explains how the parts fit together.

## Install

provcat needs Python 3.13 and [uv](https://docs.astral.sh/uv/). It is not on PyPI, so install it from the repository on GitHub:

```
git clone https://github.com/rahuldave/MahaCata
cd MahaCata
uv sync
uv run provc --help
```

The base package reads local files, GitHub, S3 and lakeFS. Google Cloud Storage, Azure and Hugging Face each need an extra, which installs the Python SDK of that service. The file system for fsspec needs the extra `fs`.

In another project, install provcat from GitHub, with the extras that you need in the brackets:

```
pip install 'provcat[hf] @ git+https://github.com/rahuldave/MahaCata#subdirectory=packages/provcat'
```

In a clone, `uv sync` installs all four extras.

## Commands

Every command but `config` takes a URI, logical or physical. These options go before the command name:

| Option | Meaning |
|---|---|
| `--config SOURCE` | A YAML file or `etcd://host:port/prefix`. "Configuration" below gives the default. |
| `--cache FOLDER` | The cache folder. "The cache" below gives the default. Cannot be combined with `--node-cache`. |
| `--node-cache FOLDER` | Lock-free `NodeBlobCache` root directory used in place of `--cache`. |
| `--offline` | Read the stores only from the cache. provcat still reads the configuration from its source, which can be etcd. |
| `--tenant NAME` | See only the shared part of the configuration and this tenant's part. The default is `PROVCAT_TENANT`. |

| Command | Output |
|---|---|
| `provc resolve URI` | The physical URI and the steps taken, as JSON. |
| `provc pin URI` | The URI with a branch or tag replaced by its commit. In a versioned bucket, a file gets its version and a folder its newest commit. |
| `provc stat URI` | One entry with its kind, size and version, as JSON. |
| `provc ls URI` | The entries in a folder, as JSON. |
| `provc find URI` | Sorted file URIs under a folder (or the file URI itself), hiding `.provcat` metadata, as JSON. |
| `provc log URI [--limit N]` | Commit records newest first on stores that record commits, as JSON. Default `--limit` is `20` (at least `1`). |
| `provc fetch URI` | The local path of the file or folder. |
| `provc cat URI` | The bytes of a file. |
| `provc put URI PATH` | Writes a local file or folder at the URI, or standard input for `-`. |
| `provc rm URI [--dry-run]` | Deletes one object. With `--dry-run`, checks writability and prints a JSON preview of the target without deleting anything. |
| `provc commit URI -m MSG [--meta K=V]` | Commits a lakeFS branch, a folder in a versioned bucket or a folder in a rooted `file` store (`versioned: true`), and prints the URI pinned to the new commit. |
| `provc branch URI --from REF` | Makes a lakeFS branch from a branch, a tag or a commit. In a bucket, copies a branch or a commit to a new branch. See [Commits in a bucket](design.md#commits-in-a-bucket). |
| `provc merge URI --from REF [-m MSG] [--meta K=V] [--strategy S]` | Merges a branch, a tag or a commit into a lakeFS branch, and prints the URI pinned to the merge commit. `--strategy` is `source-wins` or `dest-wins`. |
| `provc config show` | The configuration and its source. |
| `provc config push --to etcd://...` | Copies the configuration into etcd. |
| `provc config set KIND KEY SPEC [--stage NAME] [--tenant NAME] [--admin]` | Validates and saves an `entry`, `stage`, `scheme` or `store` in the configuration, and prints JSON. |
| `provc config delete KIND KEY [--stage NAME] [--tenant NAME] [--admin] [--dry-run]` | Removes an `entry`, `stage`, `scheme` or `store`, or previews deletion impact with `--dry-run`, and prints JSON. |

`-m MSG` is short for `--message MSG`. `commit` needs it, and `merge` uses an empty message without it. `--meta KEY=VALUE` can be given more than once.

`provc find` uses `CatalogFileSystem.find` when `fsspec` is installed, and falls back to walking `Catalog.list` otherwise. `provc rm --dry-run` checks that the URI is writable and prints the file's size and version, or a folder's entries and count, without changing the store.

For `provc config set` and `provc config delete`, `KIND` is `entry`, `stage`, `scheme` or `store`. `SPEC` is an inline JSON or YAML mapping, `@path/to/file.yaml`, or `-` for standard input. Pass `--tenant NAME` to edit `tenants.<name>`, `--admin` to edit `admin`, or neither for the shared top-level section. Schemes are shared across tenants, so `scheme` refuses `--tenant` and `--admin`.

With `provc config set stage KEY SELECTOR --stage NAME`, provcat sets only that named stage under `KEY` without replacing sibling stages. With `provc config delete stage KEY --stage NAME`, provcat removes only that named stage under `KEY` and drops `KEY` when no stages remain. With `--dry-run`, provcat opens the configuration read-only and prints the deletion impact without saving changes.

## Catalog URIs

A URI has the form `scheme://first/part/part?at=kind:value`. The part after `?at=` is the selector, which picks a version.

A **logical URI** has a scheme that the configuration defines, for example `data+table` or `code`. A **physical URI** has a scheme that names a store, for example `s3`, `github` or `file`. provcat resolves a logical URI to a physical URI in one step.

```
data+table://acme/shared/prod/agreements/qa_outputs?at=stage:production
  -> lakefs-acme://acme-data-shared/b8a2f9c123456/tables/agreements/qa_outputs

code://octocat/Hello-World/master/README
  -> github://octocat/Hello-World/README?at=branch:master
```

In the example configuration, the org is the tenant and the first part of every logical URI, as the owner is on GitHub. Each org gets its own lakeFS repositories, and each environment is a branch. Read the section "Tenants" in [the design](design.md).

| Selector | Meaning |
|---|---|
| `branch:X`, `tag:X`, `commit:X` | Use the git or lakeFS ref X. |
| `version:N` | Fill `{version}` in the template, for a model version. |
| `stage:NAME` | Look up NAME in the `stages` section and use the selector stored there. |
| `ts:TIME` | Use the newest commit of the branch made at or before TIME. TIME is a date, a date and time, or Unix seconds. The `lakefs`, `github` and `hf` drivers resolve it. A GitHub or Hugging Face URI names a branch other than the default as `ts:BRANCH@TIME`. |
| `sha256:HEX` | Match a 64-character lowercase SHA-256 OCI digest on `image://` manifests (`read_image` matches the committed `image.yaml` carrying that digest; store paths reject `sha256:`). |

A stage pointer is not the same as the `env` segment in a URI path. The `env` segment (`dev`, `staging`, `prod`) sets the environment branch or folder prefix and the governance isolation boundary. A `commit:` selector picks one immutable snapshot inside that environment. A `stage:` selector is a movable alias, such as `active`, `canary`, or `production`, that points to a stored selector (typically a `commit:`) inside that URI. See [Nouns, URIs, and resolution](nouns-and-uris.md#how-env-commit-and-stage-differ) for an example.

A bucket is a store of the `s3`, `gcs` or `azure` driver. A bucket keeps only branches in its path, and a fixed version goes in `?at=`. A bucket scheme is a logical scheme whose target is a bucket, such as `files` in the example. On a bucket scheme, the selectors work like this:

| Selector | On a bucket scheme |
|---|---|
| `branch:X` | Fills `{ref}`, so X is the first folder in the bucket. |
| `commit:ID` | Keeps `{ref}` at the default branch of the scheme, and goes on to the physical URI as `?at=commit:ID`, a provcat commit. |
| `version:ID` | Fills `{version}` if the target has one. Otherwise it keeps `{ref}` at the default branch, and goes on as `?at=version:ID`, the version of one file. |
| `tag:X` | Refused, because a bucket has no tags. |
| `ts:TIME` | Goes on to the bucket, which refuses it. |

For example, `files://acme/sales/t?at=commit:ID` resolves to `s3-acme://acme-sales/main/t?at=commit:ID`.

A logical URI reads a commit on the default branch of its scheme. A commit records its folder, and the folder holds its branch. If you commit a folder on another branch, such as `dev`, a read of the commit through the logical URI fails. The error names the physical URI that reads it. The physical URI is also what `provc commit` prints.

On any scheme, a selector that nothing uses is refused, so a read never gets the live files in place of a fixed version. `version:` needs `{version}` in the target, and `branch:`, `tag:` and `commit:` need `{ref}`. A target with `{at}`, a scheme with `pass_selector`, or a bucket that takes the selector in `?at=` also uses it.

External MCP servers, Agent-as-MCP exports, and built-in broker MCP services register under `mcp://org/domain/env/name` folders holding an `mcp.yaml` manifest (`api_version: provcat.mcp/v1`). Use `parse_mcp_manifest`, `read_mcp`, `write_mcp`, and `list_mcps` in `provcat.mcp` to validate, commit, read, and discover `external_mcp`, `agent_mcp`, and `builtin_mcp` manifests without embedding raw secrets. Isolated workflow workers call brokered tools through `/tools/bin/mcp-call`; `PydanticAIBackend` exposes them directly as a native PydanticAI toolset via `broker_gateway_toolset` in `provrun.backends.pydantic_ai`.

Under `policy:`, an optional `delivery_semantics` setting accepts the values in `MCP_DELIVERY_SEMANTICS`. Those values are `idempotent_with_key`, `connector_deduplicated`, `at_least_once` and `unsafe_to_retry`. When `delivery_semantics` is omitted, `to_dict()` leaves the key out so existing manifest digests do not change. `effective_delivery_semantics` defaults to `idempotent_with_key` when `read_only` is `true` and `unsafe_to_retry` when `read_only` is `false`.

Isolated workflow packages register under `code+pkg://org/domain/env/name` folders holding a `code.yaml` manifest (`api_version: provrun.code/v1`). They pin the source repository, commit SHA, entrypoint, runtime (`runtime.local_uv` with `sandbox: bwrap`, `sandbox_exec` or `none`, and/or `runtime.container`), lockfile or container image digest, and attestation mode. See [Nouns and URIs](nouns-and-uris.md) for the complete table of logical URI schemes and segment rules.

Cataloged container images register under `image://org/domain/env/name` (first-party default, reserving `ext`) or `image://org/domain/env/ext/<registry>/<repo...>/<tag>` (external images normalized by `canonicalize_external_image_uri`). Each folder holds an `image.yaml` manifest (`api_version: provcat.image/v1`) read, written, and discovered by `provcat.images`. Tenant-scoped `registries:` sections in `provcat.yaml` or etcd map registry hostnames to `credential_ref`, optional `username` or `username_ref`, `mirrors`, and `insecure_http` without storing raw secrets (`Catalog.registry_config`). See [Cataloged container images](images.md) for examples and workflows.

## Stores

A store is a named instance of a driver. Every driver reads. All but `github` and `hf` also write, as [the design](design.md#writes) explains. The stores `file`, `s3`, `github`, `gs`, `az` and `hf` exist without configuration. So a logical scheme cannot use one of those six names. The configuration can add more, for example a store `lakefs` that uses the `lakefs` driver with the lakeFS endpoint.

| Driver | URI | What it does |
|---|---|---|
| `file` | `file:///abs/path` | Reads and writes local files, with no cache. `fetch` returns the path itself. Option `root` confines the store to one folder and enables content-addressed `.provcat/` folder commits (`pin`, `commit`, `log`, `?at=commit:<sha256>`) by default (`versioned: true`; pass `versioned: false` to opt out). An unrooted `file` store stays unversioned. |
| `s3` | `s3://bucket/key` | Reads and writes AWS S3 or any S3-compatible server, for example MinIO. It branches in any bucket. In a bucket with versioning on, it also pins and commits. Options are `endpoint_url`, `region`, `profile` and `addressing_style`. |
| `lakefs` | `lakefs://repo/ref/path?at=ts:TIME` | Reads and writes lakeFS through its S3 gateway. It pins, commits, branches and merges through its REST API. `pin` turns a branch or a time into a commit. `ls` of an empty branch gives `[]`, and `ls lakefs://repo` lists the branches. Options are those of `s3`, plus `api_url`. |
| `github` | `github://owner/repo/path?at=branch:main` | Reads a file or a folder of a GitHub repository at a commit. `pin` turns a branch, a tag or a time into a commit. Options are `api_url`, `token_env`, `use_gh_cli` and `timeout`. |
| `hf` | `hf://datasets/owner/repo/path?at=branch:main` | Reads a file or a folder of a Hugging Face model, dataset or Space at a commit. The first part is `models`, `datasets` or `spaces`. `pin` turns a branch, a tag or a time into a commit. Options are `endpoint`, `token_env` and `timeout`. Needs the `hf` extra. |
| `gcs` | `gs://bucket/key` | Reads and writes Google Cloud Storage. It branches in any bucket. In a bucket with versioning on, it also pins and commits. Options are `project`, `endpoint_url` and `anonymous`. Needs the `gcs` extra. |
| `azure` | `az://account/container/key` | Reads and writes Azure Blob Storage and ADLS Gen2. It branches in any container. In a Blob Storage account with versioning on, it also pins and commits. ADLS Gen2 has no versions. Options are `account_url` and `connection_string_env`. Needs the `azure` extra. |

Each cloud driver uses that cloud's Python SDK and takes credentials from the usual places:

- **S3:** the environment, a profile or an instance role.
- **GCS:** Application Default Credentials.
- **Azure:** `DefaultAzureCredential`, for example `az login`, or a connection string in the environment variable that `connection_string_env` names.

Do not put keys in the provcat configuration. The GitHub driver reads a token from `GITHUB_TOKEN` or `GH_TOKEN`. If neither is set, it runs `gh auth token`. The Hugging Face driver lets `huggingface_hub` find a token, in `HF_TOKEN` or in the file that `hf auth login` writes.

Callers can also pass `credential_provider=fn` to `Catalog.open()` or `Catalog()` so stores receive per-store credentials dynamically without reading ambient host environment variables or CLI tokens. On S3-compatible and lakeFS stores, `Catalog.issue_presigned_read(uri, expires_seconds=300)` returns a short-lived read URL for a pinned file (`?at=version:` or `?at=commit:` on S3, or a pinned commit on lakeFS) so remote workers can stage inputs without holding store credentials.

## Configuration

provcat reads its configuration from the first of these sources that exists:

1. The `--config` option of `provc`.
2. The environment variable `PROVCAT_CONFIG`.
3. The file `provcat.yaml` in the current folder.
4. The built-in defaults, which have the six stores and no logical schemes.

A source that starts with `etcd://host:port/prefix` is etcd. Any other source is a YAML file. [packages/provcat/config/provcat.example.yaml](https://github.com/rahuldave/MahaCata/blob/main/packages/provcat/config/provcat.example.yaml) has every section, a logical scheme for each kind of data, one entry, an example `projects` entry and an example `apps` entry. The `projects` section registers 4-segment projects (`project://org/domain/env/project`) and the `apps` section registers 5-segment user-facing apps (`app://org/domain/env/project/app_name`) in YAML or etcd instead of in a data store or SQLite table. See [Nouns and URIs](nouns-and-uris.md). A value can read the environment with `${oc.env:NAME,default}`.

`YamlConfig` is read-only by default. Pass `writable=True` to write changes through `YamlConfig.save()`. `YamlConfig.save()` validates the configuration, writes a `.bak` backup and replaces the file atomically.

In Python, `Catalog.log(uri, limit=20)` and `provc log URI --limit N` list `CommitInfo` records newest first on object stores and lakeFS repositories that record commits.

To copy a YAML configuration into etcd, run the command below. It copies the `${...}` references as written, so each reader fills them in from its own environment. It also deletes the sections in etcd that the file does not have.

```
uv run provc --config packages/provcat/config/provcat.example.yaml config push --to etcd://localhost:2379/provcat
```

A configuration can hold a part for each tenant, in its `tenants` section, and a part for the admin, in its `admin` section. `provc --tenant acme`, or `PROVCAT_TENANT=acme`, sees the shared sections and acme's part only. Without a tenant, `provc` is the admin, and sees every part. Read "A configuration for each tenant" in [the design](design.md).

## Entries

A scheme template sends every name of a scheme to one place. An entry sends one name, or every name under a prefix, somewhere else. The `entries` section of the configuration holds them:

```yaml
entries:
  "code://acme/tokenizer/prod":
    target: "github://acme/tokenizer/{path}?at=branch:prod"
  "code://acme/tokenizer/prod/weights":
    target: "hf://models/acme/tokenizer/{path}"
  "data+table://acme/shared/prod/corpora/wiki":
    target: "lakefs-acme://acme-corpora/{ref}/wiki"
    ref: main
```

With these entries, `code://acme/tokenizer/prod/src/a.py` reads GitHub, and `code://acme/tokenizer/prod/weights/model.bin` reads Hugging Face. The code that uses the names does not change when an entry moves them.

| Rule | What it means |
|---|---|
| The longest key wins. | A key matches whole parts of the URI, so `code://acme/tok` does not match `code://acme/tokenizer`. A URI that no key matches goes to the template of its scheme. |
| `{path}` is the rest of the URI. | It holds the parts after the key, each one encoded, so a name cannot add a `?at=` or climb with `..`. A target without `{path}` serves only the URI that is its key. |
| A selector on the URI wins. | `?at=branch:`, `tag:` or `commit:` takes the place of the `?at=` of the target. So a run can fix the version of any name. |
| `{ref}` is for a branch in the path. | lakeFS keeps the branch in the path. A target with `{ref}` needs a `ref`, its default branch, and the selector of the URI fills `{ref}`. Such a target has no `?at=`. |
| `ts:` keeps the branch. | `?at=ts:TIME` asks for the commit that the branch of the target had at TIME. |
| A bucket keeps a fixed version in `?at=`. | For a target in a bucket, `commit:` and `version:` keep `{ref}` at the `ref` of the entry, and go on to the physical URI as `?at=`. `tag:` is refused. Any other store refuses `version:`. |
| A fixed target stays fixed. | A target whose `?at=` names a tag or a commit takes only `commit:` from the URI. It refuses `branch:`, `tag:` and `ts:`, which would move it. |
| A stage comes first. | `?at=stage:NAME` looks up the stage of the URI, and its selector then applies as above. |
| A key fits its scheme. | A key is a URI of a logical scheme, with no `?at=`. Its parts must match the `parts` and `match` of the scheme, as far as the key goes. A URI under the key must still fit the scheme. |
| The place is fixed. | The store name of a target, and the bucket or repository after `//`, are plain text. The store must exist. A `ref` is one part of a path, so it has no `/`. |

`provc resolve` shows the entry that a URI went through, in its `via` list. A tenant's part of the configuration can hold entries too. Each key must be a URI of that tenant, of a scheme that names its tenant part with `tenant:`. Each target must go to a store whose name ends with `-` and the tenant, as in `s3-acme`. Its bucket or repository must be named for the tenant, as `acme` or `acme-...`, as the templates name them. A tenant's entry cannot hold `${...}` values, because provcat checks it before it fills them in.

## Hooks

A hook is a function that runs at a lifecycle spot of the catalog. A recorder writes down each request. A gate refuses a request. The proxy configuration names the hooks of each app. It is a local YAML file, never in etcd:

```yaml
# ~/.config/provcat/hooks.yaml, or the file in PROVCAT_HOOKS
apps:
  default: {}
  notebook:
    cache_root: ~/.cache/provcat-notebook
    "*": [provcat.log]
    fetch: [provcat.logical_only]
```

The spots are `session`, `resolve`, `pin`, `stat`, `list`, `fetch`, `snapshot`, `open`, `read_block`, `close`, `put`, `delete`, `commit`, `admit`, `branch`, `merge` and `log`.

| Rule | What it means |
|---|---|
| The app comes from `PROVCAT_APP`. | A process reads it and the hooks file once, when it opens its first catalog. `Catalog(app=...)` can name only that app. A later change to `PROVCAT_HOOKS` or to the file has no effect. |
| No app gets `default`. | With no `PROVCAT_APP`, the process gets the `default` section of the file. If the file has no `default` section, it gets no hooks. |
| No file means no hooks. | With no `PROVCAT_APP`, no `PROVCAT_HOOKS` and no file at `~/.config/provcat/hooks.yaml`, provcat runs no hooks. |
| A missing file or app is an error. | provcat refuses to start when `PROVCAT_APP` names an app that the file does not have. It also refuses when `PROVCAT_APP` or `PROVCAT_HOOKS` is set and the file is missing. So a missing file never turns a gate off quietly. |
| Names are entry points. | Each name is a Python entry point in the group `provcat.hooks`. If two packages register one name, provcat refuses to start. |
| `"*"` runs first. | The hooks under `"*"` run at every spot, before the hooks under the spot. A name runs once at most in a chain. |
| Hooks come before the cache. | A read from the cache passes the gates too. |
| A fetch from GitHub or Hugging Face pins first. | It runs the `pin` spot and asks the store for the commit, and then it runs `fetch`. So a gate that must stop every call to the store goes under `"*"` or `pin`. |
| `cache_root` moves the cache. | It takes the place of `cache.root` for that app. |

provcat and provrun ship with these built-in hooks:

| Name | Kind | What it does |
|---|---|---|
| `provcat.log` | recorder | It writes one JSON line on stderr for each request: the spot, the logical and physical URIs, and the answer or the error. |
| `provcat.logical_only` | gate | It refuses a physical URI, so the app reads and writes only through names. The names come from the configuration that the app opens. |
| `provcat.image_basic_gate` | gate | It runs at the `admit` spot for `image://` writes and checks the URI shape, leaf name, non-root `user`, digest or `image_id`, and forbids `latest` in non-`dev` or `strict` mode. |
| `provrun.image_registry_gate` | gate | It runs at the `admit` spot for `image://` writes and enforces `ProfilePolicy.check_image` on the image URI, source kind, registry host, and mirrors. |
| `provrun.image_attestation_gate` | gate | It runs at the `admit` spot for `image://` writes and verifies `cosign` or `slsa` attestations under an isolated `DOCKER_CONFIG` directory before committing `image.yaml`. |

A hook takes three arguments, `hook(ctx, req, next)`. `ctx` holds the app, the principal and the tenant. `req` holds the spot, the logical URI, the physical URI and the other arguments. `next(req)` runs the rest of the chain and returns the answer. A gate raises `provcat.AccessDenied`.

### Hooks from a program

A program that runs the catalog for others, such as an orchestrator, passes the hooks to each `Catalog`. Then several apps can share one process:

```python
from provcat import Catalog, hooks

cat = Catalog(config, hooks={"*": [record], "fetch": [hooks.logical_only]}, app="ingest", principal="alice")
cat = Catalog(config, hooks=hooks.load("ingest", "hooks.yaml"))  # one app of a hooks file
```

| Rule | What it means |
|---|---|
| `hooks` is a dict, a `Hooks` or a `Proxy`. | A dict maps spots, and `"*"`, to lists of functions. `hooks.load(app, path)` gives the `Proxy` of one app of a hooks file, with its `cache_root`. |
| The process's hooks run last. | If `PROVCAT_HOOKS` is set, or `~/.config/provcat/hooks.yaml` exists, the caller's hooks run first, and then those of the file's `default` app, next to the store. So the process's gates see the request that runs, even if a caller's hook changes it. A caller adds hooks and never gets past one. |
| `app` and `principal` name the caller. | Each hook gets them in `ctx`. The principal is otherwise the user of the process. It must be a name, with no space at its ends and no control character. `principal` alone keeps the process's hooks. |
| An app of the hooks file needs its hooks. | If the process's hooks file names the app, the caller passes `hooks.load(app)`. Other hooks under that app's name are refused. |
| A launched process refuses them. | If a launcher started the process with `PROVCAT_APP`, a `Catalog` refuses `hooks` and `principal`. So code inside such a process cannot drop its gates. |
| The hooks go through everything. | provrun and the fsspec file system take a `Catalog`, so every read and write they make runs through the hooks of that catalog. |
| The hooks bind only that catalog. | Code in an orchestrator's process, a tool of a run for example, can make its own `Catalog` with only the process's hooks. To confine code, a launcher starts it in its own process with `PROVCAT_APP`. |


Hooks hold back code that uses the catalog. Code that calls a store directly, or writes its own configuration, gets past them. "Hooks" in [the design](design.md#hooks) explains the rest.

## Files and fsspec

`Catalog.open_file(uri, mode)` opens one file, to read with `"rb"` or to write with `"wb"`. `catalog.fs()` gives a file system for fsspec over the catalog, and it needs the extra `fs`. Both go through the hooks of the app.

```python
import fsspec
from provcat import Catalog

cat = Catalog.open()
fs = cat.fs()  # also registers the logical schemes
fs.ls("code://octocat/Hello-World/master")
with fsspec.open("code://octocat/Hello-World/master/README", "rb") as f:
    data = f.read()
```

| Rule | What it means |
|---|---|
| A read pins at open. | `open_file` looks up the URI and pins it once. The handle then reads only that version, and `f.pinned` names it. |
| A read fetches the whole file. | provcat fetches the pinned version into the cache at open. Each read runs the `read_block` spot, and `f.ranges` lists the byte ranges read. A wrapper that reads ahead, such as text mode, makes the ranges larger than the bytes its caller used. A cache of blocks, which would fetch only the parts read, is not built yet. |
| A bucket without versioning cannot be opened. | Such a file has no version to pin, so `open_file` refuses it. `Catalog.read` and `Catalog.fetch` still read it. |
| A write lands at close. | `"wb"` writes to a temporary file. `close` puts the file in the store and commits nothing. A `with` block on `open_file` that ends in an error puts nothing, and nor does a handle dropped without a close. |
| fsspec wrappers put at close. | Text mode and compression close the file even when a `with` block fails, so the partial file is put. Inside `with fs.transaction(commit_folder=..., message=...):`, writes land only when the block ends without an error, and `txn.committed_uri` gives the pinned folder commit URI. |
| Pinning and commits stay portable. | `fs.pin(uri)` returns a portable logical URI with `?at=commit:...` or `?at=version:...`. `fs.commit(folder_uri, message)` commits staged writes and returns the pinned folder URI. |
| Recursive transfers guard the store. | `fs.get`, `fs.put`, `fs.copy` and `fs.rm` support `recursive=True`. `fs.rm` refuses pinned URIs. `fs.put` refuses symlinks, invalid keys and case-colliding twins. |
| Read-only tree sync verifies bytes. | `fs.sync_readonly(rpath, lpath)` snapshots a file or folder through the catalog, copies it read-only (`0444` files, `0555` folders), verifies the SHA-256 tree digest and returns a `SyncResult`. It rejects globs, existing targets and symlinks. |
| Listing preserves selectors and hides internals. | `fs.ls`, `fs.find` and `fs.walk` normalize trailing slashes, keep `?at=...` selectors on returned URIs and hide `.provcat/` metadata paths. |
| A local file is not fixed. | `file://` pins a URI to itself, so a change to the file during a read shows. A read never goes past the size at open. |
| A folder cannot be opened. | `open_file` on a folder raises `IsADirectoryError`. Use `fs.ls` or `fs.find`. |
| Paths are whole URIs. | `fs.ls("code://...")` gives the names under the URI, as URIs of the same scheme. A `/` in a selector is written `%2F`. A path with `?at=` is never a glob pattern. |
| `fs()` registers the logical schemes. | After `cat.fs()`, `fsspec.open` and libraries built on fsspec take the logical URIs of `cat`. `cat.fs(register=False)` registers nothing. |
| A known protocol is refused. | `cat.fs()` refuses a logical scheme that fsspec already knows, such as `memory` or `data`. Store names are never registered, so `s3://` in fsspec stays fsspec's own. |
| The last catalog wins, within one caller. | If two catalogs in one process register a scheme, the second one serves it, if both have the same app, principal, tenant and hooks. A catalog with another of these is refused, so fsspec never runs one caller's reads through another caller's hooks. It uses `fs(register=False)`, or `fs(replace=True)` to take the scheme over on purpose. A notebook cell that runs again makes new hook functions, so it needs `replace=True`. The registry keeps the catalog for the life of the process. A registered file system cannot be pickled; use `register=False` to send one to another process. |
| fsspec caches are not gated. | A chained cache such as `simplecache::dd://...` keeps copies that the hooks never see. Do not use one over a catalog. |

## The cache

The cache folder is `~/.cache/provcat`, or `$XDG_CACHE_HOME/provcat` if that variable is set. The `--cache` option changes it. So does the `cache_root` of the app in the hooks file, the `cache.root` setting or the environment variable `PROVCAT_CACHE`. The first of these four that is set wins, in that order. The example configuration sets `cache.root` to `PROVCAT_CACHE` or `~/.cache/provcat`, so it ignores `XDG_CACHE_HOME`. The files have readable paths.

```
<cache>/github/<owner>/<repo>/<commit>/<path>
<cache>/hf/<kind>/<owner>/<repo>/<commit>/<path>
<cache>/<store name>/<bucket>/<key>                   an object store; for lakeFS the key holds the commit
<cache>/<store name>@version-<ID>/<bucket>/<key>      a fixed version of a file
<cache>/<store name>@commit-<ID>/<bucket>/<key>       a file or folder at a provcat commit
<cache>/.provcat/        versions, finished folders, pinned refs, snapshots and locks
```

provcat stores a GitHub or Hugging Face file under its commit, so the file never goes stale. provcat checks a file of an object store against its version before each use, and downloads it again when the version changed. The version is the ETag on S3 and Azure, and the generation on GCS. With `--offline`, provcat reads only the cache. For a branch, it uses the last commit that it pinned.

Each write of a key takes that key's lock, a file under `<cache>/.provcat/locks/`, so two processes never write one key at once. The lock files stay after the write, one for each key. The locks need a filesystem with `flock`, such as a local disk. On a network share without it, each fetch fails with `cannot write ... in the cache`, so keep the cache on a local disk. A lock is not shared between a host and a container through Docker Desktop's bind mount.

The record of a file holds its size, modification time, inode and SHA-256. provcat hashes the file again when the time or the inode changed, as after a copy of the cache. provcat does not notice a rewrite in place that keeps the size, the time and the inode.

A fetch can rewrite a cached file in place when a branch moves. So do not mount a cached path into a container. Mount a snapshot instead. `Catalog.snapshot(uri)` pins the URI, fetches that version, and copies it into `<cache>/.provcat/snapshots/<kind>/<sha256>/<name>`. The kind is `file` or `folder`, the folder name is the SHA-256 of the content, and the copy is read-only. Before provcat uses a snapshot again, it checks the digest, and it replaces a snapshot that someone changed.

For worker nodes that run concurrent containers without host `flock` locks, pass `Catalog(..., cache=NodeBlobCache(root))`. `NodeBlobCache` stores immutable `0444` blobs under `<root>/blobs/sha256/<ab>/<cd>/<sha256>`, read-only snapshots under `<root>/trees/<kind>/<digest>/<name>`, and metadata under `<root>/.provcat-node/`. Every write uses a unique temporary path and atomic `os.replace`. `project_readonly`, `project_writable`, and `assert_distinct_inodes` clone snapshots into run folders with copy-on-write when available and reject hardlinks. For demand-paged catalog reads from isolated sandboxes, `provrun`'s built-in `provcat-ro` WebMCP handler serves `provcat.list`, `provcat.stat`, `provcat.read_range`, `provcat.grep`, and `provcat.stage`, projecting pinned artifacts read-only into `/paged/<digest>` and logging `role="paged"` lineage events.

`provrun.runtime_inventory` caches immutable Docker container inspection facts separately under `<cache>/inventory/docker/<image_id_hex>.json` (or `$PROVRUN_INVENTORY_CACHE/docker/<image_id_hex>.json`), keyed strictly by the resolved immutable `image_id` (`sha256:<64 hex>`). Each cache write uses an `O_EXCL | O_NOFOLLOW` `0600` temporary file and atomic rename, and each read validates a regular file with `O_NOFOLLOW`.

## Broker Gateway routes, `/tools` environment and RLM profile knobs

Isolated sandboxes connect to the host `BrokerGatewayServer` over `/run/mahacata/broker.sock` (`PROVRUN_BROKER_SOCKET`) or a loopback/sidecar HTTP relay (`PROVRUN_BROKER_URL`, preferred when both are set). Key broker routes and knobs:

| Surface | Path or setting | Purpose |
|---|---|---|
| Broker MCP | `GET /api/v1/broker/{execution_id}/tools`, `POST /api/v1/broker/{execution_id}/mcp` | List policy-filtered tools and invoke authorized MCP servers with host-only credentials. |
| Broker LLM proxy | `POST /api/v1/broker/{execution_id}/llm/{provider}/{path}` | Forward direct LLM requests for built-in dialects (`openai`, `anthropic`, `codex`, `gemini`, `openrouter`) and host-registered custom dialects. |
| Broker normalized LLM | `POST /api/v1/broker/{execution_id}/llm/complete` | Dialect-agnostic completion endpoint for sandboxed code, `/tools/bin/llm-query`, and `provrun_tools.llm.query()`, enforcing RLM caps on the host. |
| Broker OTLP ingest | `POST /api/v1/broker/{execution_id}/otel/v1/traces` | Ingest scrubbed OTLP/HTTP JSON traces from sandboxed workers. |
| Broker human waits | `POST /api/v1/broker/{execution_id}/human/ask`, `POST /api/v1/broker/{execution_id}/mcp` (`HTTP 202`, `HumanWaitPending`) | Bearer-only (`allow_api_key=False`; rejects query parameters, path traversal, and `Transfer-Encoding`). Opens or replays non-approval waits (`worker:<key>` or `worker:auto:<seq>`; forbids `kind="approval"`, enforces monotonic `forbid_self_approval`, returns `409` on mismatches or `rejected`/`timed_out`/`cancelled`). Policy-gated MCP calls (including `L4_APPROVED_HIGH_IMPACT_ACTION`) open `policy:<effect_key>` approval waits with `ApprovalResponse` and consume `grant_consumed=True` atomically through `claim_effect_start()` on resume. |
| Broker session durability | `register_session(..., execution_store=..., store_execution_id=..., attempt_id=..., fencing_epoch=..., journal=..., requested_by_principal_id=..., requested_by_actor=...)` | Durability parameters on `BrokerGateway.register_session()` and `BrokerGatewaySession`. `effective_store_execution_id()` returns `store_execution_id` when set, or `execution_id` otherwise; `runner.py` passes them from the active `EffectInterpreter`, and `WorkflowBackend` checks and forwards them to `code+pkg://` workers. |
| Sandbox pause exit and resume staging | `EXIT_CODE_PAUSED` (`75`), `WORKER_PAUSE_EVENT_KINDS`, `mcp-call human ask`, `provrun_tools.human.ask()`, `HumanWaitPaused`, `/input/_checkpoint.json`, `/input/_wait_response.json` | `mcp-call human ask` accepts `--prompt TEXT [--kind KIND] [--schema JSON] [--ui-doc TEXT] [--wait-key KEY] [--context JSON] [--deadline-seconds N] [--required-role ROLE] [--forbid-self-approval]`; `provrun_tools.human.ask()` takes matching keyword arguments (plus Pydantic models). Both exit `75` on `HTTP 202`. `TraceImporter` accepts `"checkpoint"` and `"paused"`. `run_sandboxed_worker()` and `run_container_worker()` raise `RunPausedSignal` only when `verify_host_pause_exit()` finds an active host wait (otherwise they raise `ProvrunError`). `CodeSandboxSession.execute()` sets `CodeTurnResult.paused=True` (`wait_id`, `wait_key`, `wait_kind`) only when verified (otherwise it returns `exit_code=75`, `paused=False`). `write_worker_resume_files()` writes `0o444` files without following symlinks or hardlinks and restores read-only `/input` modes (such as `0o500` or `0o555`). |
| `/tools` env vars | `PROVRUN_TOOLS_DIR`, `PROVRUN_TOOLS_BIN_DIR`, `PROVRUN_BROKER_MAX_RESPONSE_BYTES` | Locate the read-only `/tools` root and `/tools/bin` helpers and bound broker response reads (default `4194304` bytes). |
| RLM profile caps | `execution.rlm_allowed_models`, `rlm_max_calls`, `rlm_max_concurrency`, `rlm_max_total_tokens`, `rlm_max_cost_usd` | Monotonic `ProfilePolicy` limits for nested `/llm/complete` calls (strict defaults: 64 calls, 4 concurrent). |
| Code Mode profile caps | `execution.allow_code_mode`, `code_mode_max_turns`, `code_mode_turn_timeout_s`, `code_mode_inline_stdout_bytes`, `code_mode_max_turn_output_bytes` | Monotonic `ProfilePolicy` gate and turn ceilings for `tool_mode="code"` or `"hybrid"` (strict defaults: `false`, `16` turns, `60.0`s, `4096` inline bytes, `16777216` max output bytes). |
| Code Mode spec fields | `tool_mode`, `code_runtime_image`, `code_pkg_uri`, `rlm_default_model`, `direct_mcp_tools` | Opt-in fields on `AgentSpec`, `AgentManifest`, and `SweepSetup` selecting `"direct"`, `"code"`, or `"hybrid"` execution, runtime image or `code+pkg://` venv, default RLM model, and hybrid direct MCP allowlist. |
| `code_executed` telemetry | `names`, `usage`, `bodies` tiers (`provevi.live`) | `names` exposes `turn_index`, `exit_code`, `code_turn_id`, `lang`, `timed_out`; `usage` adds `duration_ms`, byte counts, `truncated_inline`, and SHA-256 digests (`script_sha256`, `stdout_sha256`, `stderr_sha256`); paths and payloads stay gated behind `bodies`. |
| HITL profile knobs | `human_in_loop.enabled`, `forbid_self_approval`, `default_deadline_seconds`, `approval_rules`, `authority.default_level` | Monotonic `ProfilePolicy` approval rules (`quorum_policy`: `"first"`; `default_deadline_seconds` defaults to `86400`, max `315_360_000`) plus `authority_default_level` (`L4_APPROVED_HIGH_IMPACT_ACTION` gates non-`read_only` MCP tools). |
| HITL and durability telemetry | `names`, `usage`, `bodies` tiers (`provevi.live`) | `names` shows plain `wait_id`, `policy_rule`, `grant_id`, `decision`, `kind`, and integer `attempt_index` and `fencing_epoch`. `usage` adds valid SHA-256 digests (`response_schema_sha256`, `response_sha256`). Prompt, `ui_doc`, context, response, and actor body fields in event data stay behind `bodies`. |
| Workflow effects and waits | `EffectInterpreter`, `WorkflowContext.step(..., key=..., semantics=...)`, `WorkflowContext.human_ask(...)` | `ContextVar`-scoped durable step replay (`live`, `recovery`, `historical_replay`) with `effect://<effect_key>.<response_sha256>.json` blobs verified with `O_NOFOLLOW` and SHA-256. Raises `RunSettingError` on mismatches or unrecorded `historical_replay` steps, `UnsafeEffectAmbiguousError` on ambiguous or interrupted `unsafe_to_retry` effects, and `RunPausedSignal` through `provrun_waits`. Enforces `human_in_loop` floors even when `enabled=False`. |
| Checkpoint blobs and snapshots | `provrun.checkpoints` (`write_checkpoint_blob`, `read_checkpoint_blob`, `snapshot_scratch_turns`, `restore_scratch_turns`, `snapshot_workspace_delta`, `restore_workspace_delta`) | Host-only `0o700` blob directory storing `0o600` `checkpoint://<kind>.<sha256>.blob` files (`CHECKPOINT_BLOB_KINDS`: `messages`, `scratch`, `workspace`). Reads verify `O_NOFOLLOW`, `st_nlink == 1`, ownership, mode, and SHA-256. Snapshots skip symlinks, hardlinks, and special files (`WORKSPACE_DELTA_SCHEMA = "provrun-workspace-delta-v1"`). Restores reject non-regular tar entries, path traversal, directory deletions, and symlinks or non-regular targets, and widen modes when `uid_differs=True` (`0o755`/`0o644` for scratch, `0o777`/`0o666` for workspace). Caps: `MAX_CHECKPOINT_MESSAGES_BYTES` (32 MiB), `MAX_SNAPSHOT_ARCHIVE_BYTES` (32 MiB), `MAX_SNAPSHOT_UNCOMPRESSED_BYTES` (64 MiB), and `MAX_SNAPSHOT_FILES` (4,096). |
| PydanticAI checkpoints, deferred tools, and steering | `PydanticAIBackend(..., effect_interpreter=...)`, `CodeSandboxSession.reserve_turn_ids()`, `CodeSandboxSession.uid_differs`, `SqliteDurabilityMixin.list_waits_by_key_prefix()`, `list_unconsumed_steer()`, `mark_steer_consumed()`, `get_steer_message()` | Commits fenced `provrun_checkpoints` rows between turns and on `RunPausedSignal` or `DeferredToolRequests` (direct, code, and hybrid modes). Batches `DeferredToolRequests` into one `deferred:<turn>:<hash>` wait row. Before each `ModelRequestNode`, peeks `provrun_steer_inbox` and appends `UserPromptPart` entries; after checkpoint commit, marks rows consumed under `fencing_epoch` and emits `human_steered` events. On resume, restores `/scratch/turns/` (with `uid_differs` and reserved prior `turn_<id>` IDs) and `/workspace` deltas. Keeps `historical_replay` read-only and replays only completed text checkpoints. |
| Wait API, numbered SSE, steering, and app start forms | `provui.waits_api` (`GET /api/v1/waits`, `GET /api/v1/waits/events`, `GET /api/v1/waits/{wait_id}`, `POST /api/v1/waits/{wait_id}/resolve`, `GET/POST /api/v1/executions/{execution_id}/steer`, `POST /api/v1/executions/{execution_id}/resume`), `AppManifest.input_schema`, `AppManifest.ui_doc`, `prove app write --input-schema/--clear-input-schema/--ui-doc/--clear-ui-doc` | Serves RBAC-filtered waits and passes `app` and `surface` in `ActionRequest.scope`. Requires `evidence.bodies` for wait body fields and `ui_doc_ast`, and always returns redacted `execution` metadata on detail. Registers `/waits/events` before `/waits/{wait_id}` and streams numbered non-body wait events (`id: <seq>`) with `Last-Event-ID`, `after`, `execution_id`, and `once`. Enforces `required_roles` and (except on `cancelled`) case-insensitive `forbid_self_approval` across `Principal.id` and `Principal.actor`. Validates responses with Draft 2020-12 JSON Schema, resolves atomically with compare-and-swap (CAS) and a `wait_resolved` marker, and calls `JobSupervisor.resume_execution()`. Steering uses a 16 KiB UTF-8 cap (`413`), a 20-per-60s rate limit (`429` with `Retry-After`), and `(execution_id, principal.id)` idempotency (`200`/`201`/`409`). Invalid inputs return `400` or sanitized `422`, denials `403`, missing rows `404`, conflicts `409`, and malformed stored schemas `500`. Expires overdue waits lazily, in `reconcile()`, and on a `5.0`s lifespan sweep (`wait_expiry_sweep_interval_s`). Emits explicit `waiting_human`/`paused` frames and accepts optional `?once=true` on `/api/v1/executions/{execution_id}/events`, reserves `/waits` in `provui.web_guard`, and validates 64 KiB `AppManifest` start forms. |
| HITL SDK and `provr` CLI | `provclient` (`PlatformClient`, `AsyncPlatformClient`, `ConflictError`, `WaitSummary`, `WaitDetail`, `WaitResolution`, `SteerRecord`), `provr waits list\|show\|answer`, `provr steer`, `provr attach` | `provclient` exposes sync and async `list_waits()`, `get_wait()`, `stream_waits()` (with `Last-Event-ID`, `after`, `execution_id`, `once`), `resolve_wait()` (raises `ConflictError` on HTTP `409` with structured conflict `detail`), `list_steer()`, `steer_execution()` (with `Idempotency-Key` / `client_steer_id`), and `resume_execution()`. It also exposes `once: bool = False` on `stream_events()`, `StreamEvent.event_name`, `RunCompletion.wait_id`, `ExecutionError.wait_id`, `AppSummary` start-form fields (`input_schema`, `ui_doc`, `ui_doc_ast`), and `submit_and_wait(..., on_wait="return"\|"raise")`. `provr waits`, `provr steer`, and `provr attach` run locally against `executions.db` or remotely through `--server` (`PROVUI_URL`) and `--token` (`PROVUI_TOKEN`). Explicit `--executions-db`, `--store`, or `--runs` overrides `PROVUI_URL`. If you pass `--server` with any explicit local flag, the command fails with exit `1`. Conflicts exit `1`. Text output strips ANSI CSI/OSC/DCS/SOS/PM/APC, ESC, carriage returns, C0/C1 control characters, and bidirectional overrides. |
| React Approvals & Forms and App start forms | `/waits`, `/waits/{wait_id}`, `WaitEventsBus` (`waitEventsBus.ts`), `UiDocRenderer`, `WaitsView`, `EvidenceWorkspace` inline card, `AppsView` start form, `noun_api._sanitize_run_row` (`execution_id`) | `AppShell` opens one `/api/v1/waits/events` SSE stream per tab (`Last-Event-ID`), updates the active-waits badge in the sidebar and the Dashboard card (`GET /api/v1/waits?status=active&limit=100`), and passes events through `WaitEventsBus` to `WaitsView` and `EvidenceWorkspace`. `WaitsView` renders `/waits` and `/waits/{wait_id}` with filters (`status`, `kind`, `required_role`, `execution_id`), bookmarkable `<a href>` links, RBAC-safe redacted rows (`bodies_redacted=true` hides prompts, form controls, the submit button, and `Edit as JSON`, and keeps metadata and authorized `Cancel Wait`), execution steering, and `Resume Execution`. `UiDocRenderer` renders compiled `ui_doc_ast` and fallback forms from JSON Schema without HTML or JavaScript injection across `surface="full"\|"inline"\|"app_start"`, keeps user drafts across SSE refreshes (`keepDraft`), keeps `ui_doc_ast` through `mergeResolvedWait()`, and shows receipts when waits settle, expire, or return HTTP `409`. Run Detail shows inline active waits matched by `run.execution_id` or `wait.run_id` (populated by `noun_api._sanitize_run_row()` across run and evidence routes). Jobs (`/audit/jobs`) shows `Review Wait` when `metadata.active_wait_id` is set and `Resume` for `waiting_human`/`paused` rows. `LiveFeedPanel` stops on parked frames and links `Review Wait` when `wait_id` is present. App Detail renders `input_schema`/`ui_doc` start forms and streams runs inline. |
