---
title: Cataloged container images
---

MahaCata treats container images as versioned catalog objects under the `image://` URI scheme. Each `image://` folder contains an `image.yaml` manifest (`api_version: provcat.image/v1`). The manifest pins an OCI image reference to an immutable `sha256:` digest and records its source registry and lineage. On commit, `provcat` records the results of admission hooks in the manifest.

## Raw Docker tags vs `image://` entries

A raw Docker tag such as `python:3.13-slim` or `ghcr.io/acme/worker:v1` can move and has no governance record. An image under `image://` has four properties that match `code+pkg://`, `model://`, and `agent://`:

- **Immutable pins.** `image.yaml` records the resolved OCI manifest digest (`sha256:<64 hex>`), and the catalog commits the manifest to a content-addressed commit SHA.
- **Separate code and runtime.** `code+pkg://` names the Python source, entrypoint, and lockfile. `image://` names the container image that runs it. One worker image can run several code packages, and one code package can move to a patched image without changing its source.
- **Admission gates on write.** When `write_image()` commits an `image.yaml` manifest, `provcat` runs registered `admit` hooks before writing bytes to the store. It writes each check result into `admission.checks`.
- **Credential-free workers.** The host resolves `image://` and pulls by digest through `ImageResolver` with a short-lived `DOCKER_CONFIG` directory. Worker subprocesses and containers do not receive registry credentials and start with `docker run --pull=never`.

## Logical URI grammar: own vs external

Every container image URI starts with `image://<org>/<domain>/<env>/`. First-party images are the default and need no extra prefix. External third-party images use the reserved `ext/` segment:

| Origin | URI form | Example |
|---|---|---|
| Own (default) | `image://<org>/<domain>/<env>/<name>` | `image://acme/finance/dev/financial-analysis-worker` |
| External (`ext/`) | `image://<org>/<domain>/<env>/ext/<registry>/<repo...>/<tag>` | `image://acme/finance/dev/ext/docker.io/library/python/3.13-slim` |

MahaCata reserves the path segment `ext` for external images, so you cannot name a first-party image `ext`. `canonicalize_external_image_uri()` normalizes any raw OCI string into the canonical external form:

- Docker Hub shorthand (`python:3.13-slim` or `index.docker.io/library/python:3.13-slim`) normalizes to `docker.io/library/python/3.13-slim`.
- Digest-only external refs with no tag (`ghcr.io/org/tool@sha256:<hex>`) use `_digest` as the tag segment and include `?at=sha256:<hex>`.
- In `lenient` mode (`dev`), an untagged external ref defaults to `latest`. In `strict` mode (non-`dev` or `--mode strict`), `canonicalize_external_image_uri()` rejects untagged refs, and pre-flight and `image_basic_gate` reject `:latest` tags before any registry call.

## How `env`, `commit:`, `stage:`, and `sha256:` differ

Four mechanisms control which image version a run executes:

- **`env` (`dev`, `staging`, `prod`) is the boundary between environments.** It appears in the URI path (`image://acme/finance/prod/financial-analysis-worker`). It selects the storage branch or folder prefix and the default evidence mode (`dev` defaults to `lenient`, and every other `env` defaults to `strict`). `ProfilePolicy` can block cross-environment image use.
- **`?at=commit:<id>` pins one immutable `image.yaml` catalog commit.** Once written, a catalog commit does not move. Every run records the resolved commit pin in `image_uri` (`image://...?at=commit:<id>`) inside `evidence.db`.
- **`?at=stage:<name>` is a movable release pointer inside one `image://` URI.** Even inside `prod`, an image receives security rebuilds and new commits over time. A `stages:` entry in `provcat.yaml` or etcd maps rollout names such as `active`, `canary`, or `rollback` to specific `commit:` pins on that same URI:

```yaml
stages:
  "image://acme/finance/prod/financial-analysis-worker":
    active: "commit:1b9fbef93954feaf93a4a600bddbceafa7b99ce3205b2980503ab7080bffabfd"
    canary: "commit:4a2d901c8811feaf93a4a600bddbceafa7b99ce3205b2980503ab7080bff1234"
```

When a run references `image://acme/finance/prod/financial-analysis-worker?at=stage:active`, `provcat` resolves `stage:active` to its `commit:` pin and records the immutable `commit:` in evidence.

- **`?at=sha256:<hex>` selects the committed `image.yaml` with that OCI manifest digest.** `read_image()` checks the latest commit first and then walks earlier commits on that `image://` folder until it finds the manifest where `digest` matches `sha256:<hex>`. `read_image()` raises `ImageNotFoundError` (a subclass of `NotFound` and `ConfigError`) when no manifest exists, propagates `AccessDenied` from read hooks, and raises `ConfigError` for malformed manifests or `strict`-mode rejections.

## The `image.yaml` manifest

An `image.yaml` file inside an `image://` folder follows `provcat.image/v1`:

```yaml
api_version: provcat.image/v1
kind: worker
name: financial-analysis-worker
description: Financial analysis worker container
digest: sha256:1111111111111111111111111111111111111111111111111111111111111111
user: "1000:1000"
wire_protocol: provrun-worker-v1
source:
  kind: registry
  ref: ghcr.io/acme/financial-analysis-worker:v1
  registry: ghcr.io
lineage:
  source_code: code+pkg://acme/finance/dev/financial-analysis-v1
  dockerfile: Dockerfile
attestation:
  kind: mounted_source
```

Key fields:

- **`kind`:** `worker` (default for own images), `base` (default for external images), `tool`, `harness`, or `service`.
- **`digest` and `image_id`:** `source.kind: registry` requires an immutable `sha256:<64 hex>` OCI `digest`. `source.kind: local_daemon` (allowed only in `lenient` / `dev` mode) pins the local Docker `image_id` (`sha256:<64 hex>`).
- **`user`:** Required numeric `uid:gid` container user (for example `"1000:1000"`). `strict` mode and `provr images register` reject root (`0` UID or `0` GID).
- **`source`:** `kind` (`registry` or `local_daemon`), canonical OCI `ref`, normalized `registry` host, and optional `credential_ref` override. You can also set an ordered `mirrors` list to try by digest before the canonical registry.
- **`lineage`:** Optional links to `source_code` (`code+pkg://`), `dockerfile`, `lockfile_sha256`, and `base_image` (`image://`).
- **`attestation`:** `mounted_source` (the host mounts pinned code read-only at `/code`), `cosign`, `slsa`, or `none`. Optional fields are `issuer`, `subject`, and `sbom_uri`.
- **`admission`:** `write_image()` populates this section automatically from `admit` hook checks (`admitted_at` and `checks`).

## Tenant registries and host-side authentication

Configure registry authentication and mirrors per tenant in `provcat.yaml` or etcd under `tenants.<org>.registries` (or shared `registries:`):

```yaml
tenants:
  acme:
    registries:
      ghcr.io:
        username: ci-bot
        credential_ref: env:GHCR_TOKEN
        mirrors:
          - registry-mirror.acme.internal/ghcr
      docker.io:
        username: acme-docker
        credential_ref: env:DOCKERHUB_TOKEN
```

MahaCata rejects raw passwords and tokens in `provcat.yaml` and `image.yaml`. On the host, `provrun.secrets.SecretsManager` leases each `credential_ref` (`env:VAR`, `local-vault:KEY`, `azure-kv:VAULT/SECRET`, or `auth-file:/path`) only for a single `docker manifest inspect` or `docker pull`. The host writes the credential into an ephemeral `0700` `DOCKER_CONFIG` directory and deletes it immediately afterward.

Only `dev` (`lenient`) mode lets you set `insecure_http: true`, and `strict` or non-`dev` environments block it.

## Admission hooks and profile policy

Admission hooks check images on commit, and `ProfilePolicy` controls which images can run.

1. **Catalog `admit` hooks (`provcat` and `provrun`).** These hooks run inside `write_image()` before the store writes any bytes:
   - `provcat.hooks.image_basic_gate` checks URI shape, leaf name, digest or `image_id`, and non-root `user`. It blocks `:latest` and `local_daemon` in non-`dev` or `strict` mode.
   - `provrun.image_resolver.image_registry_gate` checks `source.ref`, `source.registry`, and `source.mirrors` against `ProfilePolicy.check_image`.
   - `provrun.image_resolver.image_attestation_gate` runs `cosign verify` or `cosign verify-attestation` for `cosign` or `slsa` attestations under an isolated `DOCKER_CONFIG` directory before commit.
2. **`ProfilePolicy` execution rules (`profile.yaml`).** Pre-flight, registration, refresh, and runtime enforce these settings under `execution:`:
   - `allowed_images` lists glob patterns of permitted `image://` URIs (for example `image://acme/finance/prod/*`).
   - `allowed_image_registries` lists permitted upstream registry hostnames (for example `ghcr.io` or `docker.io`).
   - `allow_external_images` controls whether `ext/` images may run (defaults to `false` in `strict`, `true` in `lenient`).
   - `allowed_image_sources` lists permitted `source.kind` values (defaults to `["registry"]` in `strict`).
   - `require_cataloged_images` rejects raw OCI refs even in `dev` when set to `true`.
   - `image_auto_register` controls whether MahaCata registers raw OCI refs or canonical unregistered `image://.../ext/...` URIs on the fly in `dev` (defaults to `false` in `strict`; never overwrites an existing manifest).

## CLI workflow (`provr images`)

Use `provr images` to inspect canonical external URIs, register own or external images, list or show manifests, and refresh digests:

```bash
# 1. Print the canonical external image:// URI for a raw OCI reference
uv run provr images uri python:3.13-slim --org acme --domain finance --env dev
```

Output:

```text
image://acme/finance/dev/ext/docker.io/library/python/3.13-slim
```

```bash
# 2. Register a first-party worker image from a registry
uv run provr images register image://acme/finance/dev/financial-analysis-worker \
  --from-registry ghcr.io/acme/financial-analysis-worker:v1 \
  --source-code code+pkg://acme/finance/dev/financial-analysis-v1 \
  --dockerfile Dockerfile \
  --attestation mounted_source \
  --description "Financial analysis worker container"
```

Output:

```text
image://acme/finance/dev/financial-analysis-worker?at=commit:1b9fbef93954feaf93a4a600bddbceafa7b99ce3205b2980503ab7080bffabfd  pin=sha256:111111111111  sha256=a2a831268c97
```

```bash
# 3. Import a third-party base image into ext/
uv run provr images import python:3.13-slim --org acme --domain finance --env dev
```

Output:

```text
image://acme/finance/dev/ext/docker.io/library/python/3.13-slim?at=commit:591e508cbb47e3592626d7a48956b57bd9d945267ecc2f9412b8fe37b9fd2970  digest=sha256:111111111111  sha256=00415b2995d2
```

```bash
# 4. List cataloged images and inspect one manifest
uv run provr images list
uv run provr images show image://acme/finance/dev/financial-analysis-worker
```

Output:

```text
image://acme/finance/dev/ext/docker.io/library/python/3.13-slim  origin=ext  kind=base  source=registry  pin=sha256:111111111111
image://acme/finance/dev/financial-analysis-worker  origin=own  kind=worker  source=registry  pin=sha256:111111111111

uri: image://acme/finance/dev/financial-analysis-worker
pinned_uri: image://acme/finance/dev/financial-analysis-worker?at=commit:1b9fbef93954feaf93a4a600bddbceafa7b99ce3205b2980503ab7080bffabfd
sha256: a2a831268c97b8f43a1e54c1505550d7b2d211145a629778e4e3c0177596b170
origin: own
api_version: provcat.image/v1
kind: worker
name: financial-analysis-worker
description: Financial analysis worker container
digest: sha256:1111111111111111111111111111111111111111111111111111111111111111
user: 1000:1000
source:
  kind: registry
  ref: ghcr.io/acme/financial-analysis-worker:v1
  registry: ghcr.io
lineage:
  source_code: code+pkg://acme/finance/dev/financial-analysis-v1
  dockerfile: Dockerfile
attestation:
  kind: mounted_source
```

```bash
# 5. Re-check a registry tag and commit a new revision only when the digest changed
uv run provr images refresh image://acme/finance/dev/financial-analysis-worker
```

Output:

```text
image://acme/finance/dev/financial-analysis-worker?at=commit:1b9fbef93954feaf93a4a600bddbceafa7b99ce3205b2980503ab7080bffabfd  unchanged (sha256:111111111111)
```

For single runs, pass `--container-image` to `provr run` to override the image declared in `code.yaml` (subject to `ProfilePolicy` and RBAC checks):

```bash
uv run provr run run.yaml --runtime single_container \
  --container-image image://acme/finance/dev/financial-analysis-worker?at=stage:active
```

## Example: Docker `code+pkg://` and `image://` evaluation sweep

An evaluation sweep can run deterministic or agentic code in a Docker container over a matrix of document and question pairs, then grade the answers. The repository includes a complete runnable example in `examples/financial_analysis`:

- `examples/financial_analysis/image.yaml` defines the worker image (`image://acme/finance/dev/financial-analysis-worker`).
- `examples/financial_analysis/code.yaml` defines the code package (`code+pkg://acme/finance/dev/financial-analysis-v1`) and sets `runtime.container.image` to `image://acme/finance/dev/financial-analysis-worker`.
- `examples/financial_analysis/manifests/docker_code_eval_sweep.yaml` defines the sweep manifest.

```yaml
run:
  org: acme
  domain: finance
  env: dev
  actor: analyst@acme.example
  bundle_scheme: run
project: project://acme/finance/dev/annual-report-analysis
experiment: experiment://acme/finance/dev/annual-report-analysis/docker-code-eval
setups:
  - name: financial-worker-docker
    backend: workflow
    model: code+pkg://acme/finance/dev/financial-analysis-v1
    runtime: single_container
questions:
  - id: acme_financials
    prompt: Extract Acme Widgets Incorporated FY2025 revenue, YoY growth, and margin ratios from the annual report.
    inputs:
      - data://acme/finance/dev/reports/acme_annual_report.txt
  - id: globex_financials
    prompt: Extract Globex Corporation FY2025 revenue, YoY growth, and margin ratios from the annual report.
    inputs:
      - data://acme/finance/dev/reports/globex_annual_report.txt
```

### Run from the CLI (`provr`)

Lint the sweep manifest against your catalog, then run it:

```bash
uv run provr lint examples/financial_analysis/manifests/docker_code_eval_sweep.yaml
```

Output:

```text
ok: no issues
```

```bash
uv run provr sweep examples/financial_analysis/manifests/docker_code_eval_sweep.yaml --isolated
```

With `--isolated`, the parent host process runs `preflight_isolated_sweep()` to authorize every `code+pkg://` source URI and `image://` URI. The host resolves and pulls each setup's container image through `ImageResolver` and passes the pinned `ResolvedImageContext` to the credential-free sweep worker. Each child run mounts the pinned document under `/input` and mounts the pinned worker source read-only under `/code`. It starts with `--pull=never`, records the pinned `image_uri` and `image_digest` on `run_created`, and records `image_digest` and `image_id` on `sandbox_started` in `evidence.db`.

### Run from the web UI (`provui`)

The same sweep manifest runs through the `provui` web server and Evaluation Workbench:

1. **Lint (`POST /api/v1/evals/lint`).** The server checks broker `catalog.read` and store confinement on the `code+pkg://` manifest, transitive `source.repo`, and `image://` manifest. It then returns the validation result and sweep DAG.
2. **Submit (`POST /api/v1/evals/sweeps`).** The server runs `preflight_isolated_sweep()` with `on_code_source_uri` and `on_image_uri` callbacks that check `catalog.read`, `run.create`, and store confinement. It then materializes each setup's image on the host through `materialize_isolated_sweep_images()` and enqueues the credential-free sweep worker with `resolved_images`.
3. **Inspect in `/images`.** Open **Catalog & Registries -> Images** (`/images`) in `provui` to filter own and external images. You can inspect commits, stage pointers, admission results, and lineage links (`base_image`, `source_code`). You can also refresh tags and browse runs linked by `SqliteStore.runs_of_image()`.
