# Spec 1: Cataloged container images, admission hooks, and core registry auth

## Summary

This specification defines container images as a first-class catalog noun in MahaCata (`image://`). Every container image gets a versioned `image.yaml` manifest, a canonical URI form, immutable SHA-256 digest pins, host-side registry authentication through `SecretsManager`, and policy-gated catalog admission hooks.

Part 1 covers the `image://` catalog contract, Docker Hub and generic OCI token authentication with digest-verified mirrors, and local daemon images (`local_only`). Part 1 also covers `code+pkg://` integration, `provui` `/images` views, and `docs/images.md`.

Part 2 (`internal_docs/image-distribution-spec.md`) will be drafted in parallel during Part 1 implementation. It covers cloud role token exchange for Azure Container Registry, Google Artifact Registry, and AWS ECR. It also covers Uncloud `unregistry` over SSH and `oci_layout` bundles staged through `NodeBlobCache`.

## 1. Problem statement

Container execution in `provrun` currently treats container images as raw strings inside `code.yaml` (`runtime.container.image`). Six architectural gaps follow from that design:

1. **No catalog identity or reuse.** Shared base images such as `python:3.13-slim`, CLI harness images, and service containers have no catalog entry. Twenty `code+pkg://` packages that rely on `mounted_source` duplicate the same raw image string, digest, and user settings.
2. **No authenticated registry pulls.** `verify_container_attestation()` and `run_container_worker()` in `packages/provrun/src/provrun/docker_orchestrator.py` run no explicit `docker pull` and inherit ambient `~/.docker/config.json` from the host environment.
3. **No mirror fallback with digest verification.** Anonymous Docker Hub pulls hit `429 Too Many Requests` rate limits if callers do not configure credentials or pull through mirrors (`mirror.gcr.io`, `public.ecr.aws`) verified against an immutable digest.
4. **Coarse governance.** `ProfilePolicy.allowed_image_registries` can only permit or block whole registry prefixes. It cannot permit one vetted Docker Hub image without opening all of `docker.io`, and it cannot separate first-party images from external images or local builds.
5. **No admission gate when assets enter the catalog.** `provcat.hooks` intercepts low-level storage operations (`put`, `commit`, `fetch`). It has no admission spot that validates manifests, runs security checks, and records verdicts before an image enters the catalog.
6. **No image lineage or UI visibility.** `provui` lists models, agents, MCP services, and code packages. Operators still lack a page to inspect container images, digests, attestation verdicts, and the runs that used them.

## 2. How `image://` differs from `code+pkg://`

`code+pkg://` models an authored program or workflow, while `image://` models a container image artifact. The boundary matches the split between `agent://` and `model://`. An `agent.yaml` manifest points to a `model://` URI instead of duplicating provider URLs, cost tables, and credentials. In the same way, `code.yaml` points to an `image://` URI instead of duplicating registry hosts, mirrors, auth references, and base-image lineage.

| Dimension | `code+pkg://` (`code.yaml`) | `image://` (`image.yaml`) |
|---|---|---|
| What it models | Authored workflow, agent, tool, or harness (`source.repo`, Git commit, `uv.lock`, `io_schema`). | Container image artifact (`digest`, `platforms`, `user`, `source`, `lineage`, `attestation`). |
| Local `uv` runtime | Supports `runtime.local_uv` (`bwrap` or `sandbox_exec`) in `dev`. | Container artifact only; has no `local_uv` mode. |
| Distribution and auth | Delegates image materialization to `image://`. | Owns registry refs, mirrors, `SecretsManager` auth, and `local_daemon` or future `unregistry` and `oci_layout` transports. |
| Cardinality | One manifest per code package. | Many `code+pkg://` packages can share one base `image://` manifest. |
| Other consumers | Runs only `code+pkg://` packages. | Used directly by `code+pkg://`, declarative runners, CLI harnesses, and service containers. |
| Governance rules | `allowed_code_uris`, `allow_dirty_code`, `allowed_runtimes`. | `allowed_images`, `allow_external_images`, `allowed_image_sources`, `allowed_image_registries`, `image_auto_register`. |

## 3. URI grammar and naming rules

MahaCata uses one logical scheme, `image://`, for both first-party images and external images. Our own images are the default form. External images carry an explicit `ext/` segment and reflect the canonical raw OCI image reference in the path.

### 3.1 First-party (own) images

First-party images use 4 segments, which keeps them uniform with `agent://`, `mcp://`, `profile://`, and `code+pkg://`:

```text
image://<org>/<domain>/<env>/<name>
```

Example:

```text
image://acme/finance/prod/benefits-worker
```

Validation rules for `<name>`:

- Must match `^[a-z0-9][a-z0-9-]{0,127}\Z`.
- Cannot equal the reserved literal `ext` (the same reservation pattern as `RESERVED_APP_NAMES` in `packages/provcat/src/provcat/config.py`).
- Stays transport-independent across environments. The logical name `benefits-worker` does not change when `dev` uses `local_daemon` and `prod` uses a private registry.

### 3.2 External images and deterministic auto-translation

External images live under the reserved `ext` prefix with 7 or more URI parts (`org`, `domain`, `env`, `ext`, `<registry>`, at least one `<repo>` segment, and `<tag>`):

```text
image://<org>/<domain>/<env>/ext/<registry>/<repo...>/<tag>
```

A pure library helper, `canonicalize_external_image_uri(raw_ref, *, org, domain, env, mode="lenient")`, converts any raw OCI image string into its canonical `image://` URI with Docker normalization rules:

1. Reject flag-like strings (`-` prefix), control characters, whitespace, and empty path segments.
2. Split any final `@sha256:<64-hex>` digest and attach it as `?at=sha256:<64-hex>` on the returned URI.
3. Check whether `"/"` appears in the remaining string. If `"/"` is present and the first slash-delimited component contains `.` or `:` or equals `localhost` (case-insensitive), lowercase that component as `<registry>` and keep the rest after the first `/` as `<repo_and_tag>`. Otherwise set `<registry>` to `docker.io` and keep the entire remaining string as `<repo_and_tag>`.
4. Normalize legacy Docker Hub aliases (`index.docker.io`, `registry-1.docker.io`) on `<registry>` to `docker.io`.
5. Split `:<tag>` strictly on the final segment of `<repo_and_tag>` (never on `<registry>`, so host ports such as `localhost:5000/worker` stay intact). If no tag is present and a digest is present, use `_digest` as `<tag>`. If neither tag nor digest is present, default to `latest` when `mode == "lenient"` and fail validation when `mode == "strict"`.
6. If `<registry>` is `docker.io` and `<repo>` has only one segment, insert `library/` before it.
7. Validate each segment against `provcat.uri` segment rules (rejecting `.` and `..` as whole segments while keeping OCI tag dots such as `v1..2`). Require lowercase `<repo>` segments (rejecting uppercase repo names per OCI Distribution rules), and validate `<tag>` against `^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}\Z` (which includes `_digest`).

| Raw OCI image string | Canonical `image://` URI (`acme/platform/prod`) |
|---|---|
| `python:3.13-slim` | `image://acme/platform/prod/ext/docker.io/library/python/3.13-slim` |
| `INDEX.DOCKER.IO/python:3.13-slim` | `image://acme/platform/prod/ext/docker.io/library/python/3.13-slim` |
| `fsouza/fake-gcs-server:1.52.2` | `image://acme/platform/prod/ext/docker.io/fsouza/fake-gcs-server/1.52.2` |
| `mcr.microsoft.com/azure-storage/azurite:3.35.0` | `image://acme/platform/prod/ext/mcr.microsoft.com/azure-storage/azurite/3.35.0` |
| `localhost:5000/worker@sha256:aa...` | `image://acme/platform/prod/ext/localhost:5000/worker/_digest?at=sha256:aa...` |
| `myorg.azurecr.io/finance/worker:1.4.0@sha256:aa...` | `image://acme/platform/prod/ext/myorg.azurecr.io/finance/worker/1.4.0?at=sha256:aa...` |

### 3.3 `schemes.image` configuration and discovery depth

Add the canonical `image` scheme to `packages/provcat/config/provcat.example.yaml` using the 3-key `match` map (`org`, `domain`, `env`) matching `schemes.data` and the `lakefs-{org}` store used by sibling schemes (`agent`, `profile`, `mcp`, `code+pkg`):

```yaml
schemes:
  image:
    parts: [org, domain, env]
    rest: path
    ref: "{env}"
    tenant: org
    match:
      org: "[a-z0-9]{1,20}"
      domain: "[a-z0-9](?:[a-z0-9-]{0,35}[a-z0-9])?"
      env: "[a-z0-9][a-z0-9_-]{0,19}"
    target: "lakefs-{org}://{org}-ml-{domain}/{ref}/images/{path}"
```

For single-node rooted `file` workspace configs (such as `examples/benefits_navigator/src/benefits_navigator/bootstrap.py`), omit `ref` and pass selectors through to the rooted store:

```yaml
schemes:
  image:
    parts: [org, domain, env]
    rest: path
    pass_selector: true
    target: "local:///images/{org}/{domain}/{env}/{path}"
```

Because `TemplateResolver` accepts any URI with 3 or more parts when `rest:` is set and cannot apply `match:` rules to `rest`, `validate_image_uri()` runs in `provcat.images` CRUD and in the `admit` gate. It enforces **exactly 4** parts for own URIs (`name != "ext"`), rejecting 3-part and 5-or-more-part non-`ext` URIs. It enforces **7 or more** parts for `ext` URIs (`org`, `domain`, `env`, `ext`, `<registry>`, at least one `<repo>` segment, and `<tag>`), rejecting 4-, 5-, and 6-part `ext` URIs. In addition, `list_images()` passes `max_depth=16` (above `_DEFAULT_MAX_DEPTH = 8` in `packages/provcat/src/provcat/discover.py`) to `discover_manifest_folders_detailed()` so multi-segment `ext/<registry>/<repo...>/<tag>/image.yaml` folders are never truncated.

## 4. Environments, commits, stages, and Docker SHA pins

MahaCata separates four versioning concepts. Every catalog noun uses the first three, and `image://` adds the fourth for OCI content identity.

| Concept | Syntax | Mutable? | Role |
|---|---|---|---|
| **Environment (`env`)** | Path segment (`dev`, `staging`, `prod`) | Branch or folder tip moves on commit | Storage namespace, branch, and governance isolation boundary. |
| **Catalog commit** | `?at=commit:<provcat-sha>` | Immutable | Exact snapshot of `image.yaml` inside that environment. |
| **Stage pointer** | `?at=stage:<name>` | Movable pointer in `stages:` | Named release alias inside one URI (`active`, `canary`, `rollback`) that resolves to a `commit:` (or another selector on non-image schemes). |
| **OCI content digest** | `digest: sha256:<64-hex>` (or `?at=sha256:<64-hex>`) | Immutable | Exact Docker or OCI manifest or image-index hash pulled by the container runtime. |

### 4.1 Environment isolation and stage pointers

An environment (`dev`, `staging`, `prod`) separates storage and access policy. Writes to `dev` never touch `prod` storage, and a `prod` profile blocks cross-environment reads through `ProfilePolicy` allowlists (`allowed_models`, `allowed_code_uris`, `allowed_mcp_servers`, `allowed_cross_env_mcps`, `allowed_images`). Reading a URI in `prod` with no `?at=` selector reads the latest commit on `prod`.

A stage pointer (`?at=stage:<name>`) selects one specific commit inside that URI's commit history. Even inside `prod`, an image accumulates many commits over time as security patches ship. Stage entries in `provcat.yaml` or etcd let operators label `prod` commits by rollout role (`active`, `canary`, or `rollback`):

```yaml
stages:
  "image://acme/finance/prod/benefits-worker":
    active: "commit:a1b2c3d4..."
    canary: "commit:e5f60718..."
    rollback: "commit:99aabbcc..."
```

For `image://` URIs, `validate_config()` rejects non-`commit:` stage targets so a stage pointer can never silently resolve to a moving branch or timestamp. At run start, `provcat` resolves `?at=stage:active` to `?at=commit:a1b2c3d4...` and records both the immutable `commit:` and the Docker `sha256:` digest in `provevi`. Older `provcat` examples name a stage `stage:production` on a `.../prod/...` URI. In that example, `prod` is the environment and `production` is only the stage label for a commit inside `prod`.

### 4.2 Two-layer SHA pins and `?at=sha256:` support

Container image pins mirror `code+pkg://` pins, with explicit selector support in `provcat.uri`:

1. **Register and refresh resolve the latest SHA.** The `provr images register` and `provr images refresh` commands query the registry (or local Docker daemon) for the tag's current OCI manifest or index SHA-256. Each command writes `digest: sha256:<64-hex>` into `image.yaml` and commits `image.yaml` to `provcat`. When an upstream tag moves to a newer build, `refresh` creates a new `image.yaml` commit while older commits keep their previous digest.
2. **Runtime pulls only by immutable digest.** `ImageResolver` resolves `image://` to a committed `image.yaml` and pulls `<ref_without_tag>@sha256:<digest>`, never a mutable tag. After the pull, it verifies that the local Docker daemon holds that exact digest (or `image_id` for `local_daemon`).
3. **Direct SHA selector (`?at=sha256:<64-hex>`).** Extend `packages/provcat/src/provcat/uri.py` so `_KIND` accepts `sha256` (for example `re.compile(r"[a-z][a-z0-9]*")` with 64-hex validation when `kind == "sha256"`). Keep `TemplateResolver` rejecting `sha256:` on store paths so non-image schemes cannot misuse it. In `provcat.images.read_image()` and `ImageResolver`, intercept `?at=sha256:<64-hex>` before calling `TemplateResolver`, check the latest committed `image.yaml` (and scan up to 64 prior commits from `catalog.log()` if needed), and return the matching commit pinned as `?at=commit:<provcat-sha>`. Fail closed if no commit carries that exact digest. Update `ResourceBroker.decide()` in `packages/provrun/src/provrun/access.py` to treat `sha256:<64-hex>` on `image://` URIs as an immutable pin alongside `commit:` and `version:`.
4. **Strict versus lenient rules.** In `strict` mode, an `image://` URI must resolve to a pinned catalog commit (`?at=commit:`, `?at=stage:` mapped to `commit:`, or `?at=sha256:` matched to a commit) and carry a 64-hex `digest`. In `dev` (`lenient` mode), an unpinned `image://` URI reads the latest committed `image.yaml` and records both the resolved catalog commit and Docker SHA in `provevi`.

## 5. `image.yaml` schema and `provcat.images` module

### 5.1 Module home

The manifest schema, URI validator, auto-translator, and catalog read/write/discovery helpers live in `packages/provcat/src/provcat/images.py`, which follows `packages/provcat/src/provcat/mcp.py`. Keeping the schema in `provcat` lets `provcat`, `provevi`, `provrun`, and `provui` share one implementation without circular imports. Registry authentication, Docker pulls, and `cosign` checks live in `packages/provrun/src/provrun/image_resolver.py`.

### 5.2 Manifest schema (`provcat.image/v1`)

Every cataloged image is a folder committed in a tenant catalog store that holds `image.yaml`:

```yaml
api_version: provcat.image/v1
kind: base              # worker | base | harness | tool | service
name: 3.13-slim         # Matches final URI segment
description: Official Python 3.13 slim base image for isolated mounted_source workers

digest: sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
image_id: null          # Local Docker image ID (required for local_daemon; optional for registry)
platforms:
  - linux/amd64
  - linux/arm64
user: "1000:1000"       # Default non-root UID:GID inherited by container runs
wire_protocol: null     # Optional default (for example provrun-worker-v1)

source:
  kind: registry        # registry | local_daemon (oci_layout added in Spec 2)
  ref: docker.io/library/python:3.13-slim
  registry: docker.io   # Lookup key into provcat.yaml registries:
  mirrors:
    - mirror.gcr.io/library/python:3.13-slim
    - public.ecr.aws/docker/library/python:3.13-slim
  credential_ref: null  # Optional override; defaults to registries.<registry>.credential_ref

lineage:
  source_code: null     # Optional pinned code+pkg://...?at=commit:... or code://...?at=commit:...
  dockerfile: null      # Optional relative Dockerfile path inside source_code
  lockfile_sha256: null # Optional uv.lock or package-lock.json SHA-256
  base_image: null      # Optional pinned image://...?at=commit:...

attestation:
  kind: none            # none | mounted_source | cosign | slsa
  issuer: null          # Optional OIDC issuer for cosign
  subject: null         # Optional certificate identity regexp for cosign
  sbom_uri: null        # Optional pinned data://... SBOM document

admission:
  admitted_at: "2026-12-17T00:00:00Z"
  checks:
    - hook: provcat.image_basic_gate
      status: passed
      details: "digest pinned; non-root user 1000:1000"
```

Example for a local development image (`source.kind: local_daemon`):

```yaml
api_version: provcat.image/v1
kind: worker
name: benefits-worker
description: Local hardened Benefits Navigator worker image

digest: null
image_id: sha256:4a7f2b9e8c1d0f3a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a
user: "1000:1000"
wire_protocol: provrun-worker-v1

source:
  kind: local_daemon
  ref: mahacata-benefits:dev
  transport: local_only # local_only in Part 1; unregistry added in Spec 2

lineage:
  source_code: code+pkg://acme/benefits/dev/benefits-v1?at=commit:1234abcd...
  dockerfile: examples/benefits_navigator/Dockerfile
  base_image: image://acme/platform/dev/ext/docker.io/library/python/3.13-slim?at=commit:5678ef01...

attestation:
  kind: mounted_source
```

Validation invariants in `parse_image_manifest()`:

1. Reject unknown top-level and nested keys so typos never weaken policy enforcement.
2. Reject forbidden raw-secret key names (`token`, `secret`, `password`, `passwd`, `key`, `bearer`, `credential`, `cookie`, `value`) anywhere inside `source` or `attestation`, as `provcat.mcp` does.
3. Validate `name` separately by origin. Require `^[a-z0-9][a-z0-9-]{0,127}\Z` (and not `ext`) for `own` manifests, and `^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}\Z` (matching the final `<tag>` or `_digest` segment) for `ext` manifests.
4. Require `user` to match `^\d+:\d+\Z` and reject any root UID or GID (`uid == 0 or gid == 0`, matching `_validate_container_user()` in `packages/provrun/src/provrun/docker_orchestrator.py`) in `strict` mode and in `provcat.image_basic_gate`.
5. Require `digest` to match `^sha256:[0-9a-f]{64}\Z` whenever set, and require `image_id` to match `^sha256:[0-9a-f]{64}\Z` when `source.kind == "local_daemon"`.
6. Validate `source.credential_ref` against `VALID_CREDENTIAL_SCHEMES` (`env:`, `local-vault:`, `azure-kv:`, `vault:`, `role:`, `auth-file:`).
7. Validate `lineage.base_image` as an `image://` URI and reject self-references.

Public API exported from `provcat.images`:

- `ImageManifest`, `ImageSource`, `ImageLineage`, `ImageAttestation`, `ImageAdmission`, `AdmissionCheck`
- `validate_image_uri(uri)` (returns parsed `Uri`, `origin` in `{"own", "ext"}`, and validated segments)
- `canonicalize_external_image_uri(raw_ref, *, org, domain, env, mode="lenient")`
- `parse_image_manifest(data, *, uri="", pinned_uri="", sha256="")`
- `read_image(catalog, uri, *, mode="lenient")`
- `write_image(catalog, uri, manifest, *, message="")`
- `list_images(catalog, *, tenant=None, origin=None, env=None, kind=None, max_depth=16)`

## 6. Registry configuration and `SecretsManager` auth

### 6.1 Tenant-scoped `registries:` in `provcat` config

Add `registries` to `SECTIONS` and `TENANT_SECTIONS` in `packages/provcat/src/provcat/config.py`, alongside `stores`, `projects`, and `apps`:

```yaml
tenants:
  acme:
    registries:
      docker.io:
        credential_ref: local-vault:dockerhub_ro
        username: acme-ci
        mirrors:
          - mirror.gcr.io
          - public.ecr.aws/docker
      ghcr.io:
        credential_ref: env:GHCR_PULL_TOKEN
        username: x-access-token
      localhost:5000:
        credential_ref: env:LOCAL_REG_TOKEN
        username: testuser
        insecure_http: true   # Allowed only in dev / lenient mode
```

Multi-tenant isolation and validation rules for `registries:` in `packages/provcat/src/provcat/config.py`:

- Because two tenants (`acme` and `globex`) both configure unprefixed hostnames such as `docker.io`, `view(cfg, None)` must **not** flat-merge tenant `registries:` into a single shared dict (which would collide in `validate_config()`, `YamlConfig.save()`, and `EtcdConfig.save()`). Instead, `view(cfg, tenant)` exposes that tenant's `registries:` under `out["registries"]`, and `view(cfg, None)` stores per-tenant registry tables under a tenant-keyed map (plus optional `admin` defaults) exposed through `catalog.registry_config(host, tenant=org)`.
- `validate_config()` rejects raw passwords or tokens, permits only `credential_ref` (using `VALID_CREDENTIAL_SCHEMES`) with optional `username` or `username_ref`, validates `mirrors` entries as valid registry host or host/prefix strings (no schemes, no `..`, no whitespace), and requires `insecure_http` to be a boolean.
- `ImageResolver` and `ProfilePolicy` forbid `insecure_http: true` outside `dev` (`lenient` mode), even if set on a tenant config.
- Keeping registry auth in `provcat.yaml` or etcd makes `image.yaml` portable across tenants and environments. An `image.yaml` `source.credential_ref` overrides the host entry when needed.

### 6.2 Part 1 registry auth: Docker Hub and generic OCI tokens

Part 1 implements the host-side OCI auth materializer for Docker Hub and standard OCI registries (`ghcr.io`, `mcr.microsoft.com`, local `registry:2`):

1. `SecretsManager.resolve(credential_ref, ttl_seconds=...)` resolves the token strictly on the host into a `SecretLease` whose `repr()` and `redacted_dict()` never expose raw secrets.
2. Support single-secret refs (paired with `username` from `registries:` config, defaulting to `x-access-token` for `ghcr.io`) and structured `{username, password}` entries in `local-vault:` or `env:`.
3. For Docker Hub (`docker.io`), write auth entries under `https://index.docker.io/v1/` and `index.docker.io` (the canonical keys that Docker CLI and `go-containerregistry`/`cosign` read for `docker.io`).
4. For mirrors (`mirror.gcr.io`, `public.ecr.aws/docker`), map `<registry>/<repo>@sha256:<digest>` to the mirror path (for example `mirror.gcr.io/library/python@sha256:<digest>`) and pull by digest. If a mirror misses or returns a different digest, skip it and fall back to the next mirror or the canonical registry. Never send Docker Hub credentials to a third-party mirror host.

### 6.3 Ephemeral `DOCKER_CONFIG` lifecycle and host-per-target isolation

Registry credentials never mutate `~/.docker/config.json` and never enter the worker container:

1. Create a separate host-only temporary `DOCKER_CONFIG` directory (mode `0o700`, `tempfile.mkdtemp(prefix="mc-docker-auth-")`) for each target host operation so credentials for one registry never leak to a mirror host.
2. When contacting a registry with a leased credential, atomically write `config.json` (mode `0o600`, symlink-checked before write) containing only the auth entry (or Docker Hub canonical keys) for that target host. When contacting an unauthenticated mirror or a public registry with `ambient_credentials_allowed=False` (`strict` mode), write an empty `{"auths": {}}` so `docker` and `cosign` cannot fall back to `~/.docker/config.json`.
3. Run host-side `cosign verify` and `cosign verify-attestation` (`slsa`) against the canonical `<source.ref>@sha256:<digest>` (or configured `COSIGN_REPOSITORY`) inside `ImageResolver` while the canonical registry lease is live, passing `--certificate-identity-regexp` when `attestation.subject` is configured.
4. Run explicit `docker pull <pull_target>@sha256:<digest>` with a minimal environment (`PATH`, `DOCKER_CONFIG=<tmp_dir>`, and allowlisted proxy or CA variables).
5. Verify the pulled image in the local daemon (`docker image inspect`) against the pinned `sha256:` digest. Do not rely on `docker tag` to manufacture a canonical `RepoDigest` for a mirror pull, because `docker tag` only creates a `RepoTag`. Instead, record the verified pulled `RepoDigest` (`image_resolved_ref`, for example `mirror.gcr.io/library/python@sha256:<digest>`) and daemon `image_id` (`sha256:<64-hex>`), and pass that verified ref or `image_id` to `docker run --pull=never`.
6. Delete every `<tmp_dir>` inside `finally:`. Override `revoke()` on `ChainedSecretsManager` and `SecretsManager` subclasses so manager-tracked temp auth dirs and lease revocation state are cleaned up on `revoke(lease)` without mutating frozen `SecretLease` objects.
7. Start the worker container with `docker run --pull=never ...` and zero `DOCKER_CONFIG` variables or credential mounts.

## 7. Catalog admission hooks and policy-gated auto-registration

### 7.1 The `admit` hook spot in `provcat.hooks`

`provcat.hooks` runs middleware hooks around `resolve`, `pin`, `fetch`, `put`, and `commit`. This spec adds one new lifecycle spot, **`admit`**, to `SPOTS` in `packages/provcat/src/provcat/hooks.py`:

- **When `admit` runs.** `write_image()` always runs `catalog.hooks` at spot `"admit"` before committing `image.yaml` (there is no `admit=False` bypass flag). The same spot is reusable later for `data://` ingestion and stage promotion.
- **Middleware contract.** Every `admit` hook follows `Hooks.run()` middleware semantics (`packages/provcat/src/provcat/hooks.py`). Each hook inspects `Request(spot="admit", logical=uri, physical=physical_uri, args={"kind": "image", "manifest": manifest_dict, "origin": origin, "mode": mode, "auto_registered": bool, "checks": checks_list})`. It either raises `AccessDenied(reason)` to block the write, or appends its verdict (`{"hook": name, "status": "passed", "details": ...}`) to `req.args["checks"]` and calls `return next(req)`. The final `work(req)` callback stamps `req.args["checks"]` into `manifest.admission.checks` and commits `image.yaml`.
- **Execution boundary.** Heavy admission checks (such as CVE scanners or SBOM generation) run once when an image enters the catalog. Container start performs only fast digest and configured signature checks against the admitted commit.

Package boundaries for built-in Part 1 admission hooks (respecting `provcat`'s zero dependency on `provrun` and `provevi`):

1. **`provcat.image_basic_gate`** (in `provcat`, registered under `provcat.hooks`) enforces valid `validate_image_uri()`, non-root `user`, valid `digest` or `image_id`, and no `latest` tag in non-`dev` environments.
2. **`provrun.image_registry_gate`** (in `provrun`, registered under `provcat.hooks`) checks `source.ref`, `source.registry`, and every `source.mirrors` entry against configured allowlists when attached by `provrun` or `ImageResolver`.
3. **`provrun.image_attestation_gate`** (in `provrun`, registered under `provcat.hooks`) is an optional hook that runs `cosign verify` or `cosign verify-attestation` (`slsa`) with ephemeral `DOCKER_CONFIG` before admitting `cosign` or `slsa` images.

### 7.2 Policy-gated on-the-fly auto-registration

Minting catalog entries automatically when code or a user names a raw Docker ref helps local work, but unchecked runtime minting breaks catalog trust boundaries in production. MahaCata separates translation from minting:

1. **Auto-translation is always available.** `canonicalize_external_image_uri()` converts any raw OCI ref into an `ext/...` URI in Python and CLI calls.
2. **Policy-controlled auto-minting.** `ProfilePolicy.image_auto_register` controls whether `ImageResolver` may mint a missing `ext/...` catalog entry at runtime:
   - In `dev` (`lenient` mode) when `image_auto_register` is `true`, a catalog miss for a raw OCI ref or unregistered `ext/...` URI evaluates full `ProfilePolicy.check_image()` (including `allow_external_images`, `allowed_images`, `allowed_image_sources`, and `allowed_image_registries`). It then resolves the tag's current `@sha256:` digest (or local daemon `image_id`), runs the `admit` hook chain, and commits `image.yaml` to `provcat`.
   - In `strict` profiles (`staging` and `prod`), `image_auto_register` defaults to `false`. Any image not already registered and admitted fails closed with `AccessDenied`. Operators or CI register and admit images beforehand with `provr images register` and optionally move a `stages:` pointer.

## 8. Integration across `provrun`, `provevi`, and `code+pkg://`

### 8.1 `Broker.authorize_container_image()` and pre-start `ImageResolver`

Mirroring `Broker.authorize_model()` in `packages/provrun/src/provrun/access.py`:

1. Add `authorize_container_image(ctx, image_ref, *, catalog, env, code_uri=None, mode="lenient", secrets_manager=None)` to `Broker(ABC)`, `ResourceBroker`, and `_ProfileBoundBroker`. It evaluates full `ProfilePolicy.check_image(...)`, resolves the `image://` manifest (or auto-registers if permitted), verifies `ambient_credentials_allowed`, leases the host registry credential through `SecretsManager`, and returns `(Grant, ImageManifest | None, SecretLease | None)`.
2. Keep `preflight_isolated_run()` strictly read-only so `--dry-run` and `POST /api/v1/runs?dry_run=true` never pull images, lease credentials, run `cosign`, or auto-register `image.yaml`.
3. Run `authorize_container_image()` and `ImageResolver.ensure_image(grant, manifest, lease, *, catalog, env, secrets_manager, policy, expected_source_commit=None)` strictly on the host before container start, splitting the two dispatch paths cleanly:
   - **Direct host runs (`SingleRunExecutor` and `LocalDockerOrchestrator`).** `LocalDockerOrchestrator` accepts optional `Catalog` and `SecretsManager` (or a pre-built `ResolvedImageContext`). Before `InProcessBackend._supervise()` runs, the host executor calls `authorize_container_image()` and `ImageResolver.ensure_image(...)`, attaches the verified `ResolvedImageContext` (`image_resolved_ref`, `image_id`, `image_pinned_uri`, `image_yaml_sha256`, `attestation_verified`, `registry_lease_id`) onto `RunSpec` (through `runner._steps()`), and passes it into `InProcessBackend._supervise()` and `run_container_worker()`.
   - **Isolated subprocess runs and sweeps (`provr --isolated` and `provui` runs/sweeps).** Before spawning `orchestrator_worker.py` or `provui/worker.py`, the host launcher runs `authorize_container_image()` and `ImageResolver.ensure_image(...)` with the app's `Catalog`, compiled `ProfilePolicy`, and host `SecretsManager` (exposed on `app.state` and `JobSupervisor` in `provui`). In CLI runs and sweeps that happens in `cli.py` prior to `LocalProcessOrchestrator.submit()`. In `provui`, single runs materialize in `jobs_api.py:create_run` (after `if payload.dry_run:`). Web sweeps materialize per container setup in `eval_api.py:enqueue_sweep`. Both lift the temporary `code+pkg://` sweep ban in `eval_api.py` and `provui/worker.py:_assert_sweep_confined()` by adding `on_code_source_uri` and `on_image_uri` RBAC and confinement callbacks to `preflight_isolated_run()`, `preflight_isolated_sweep()`, and `_assert_sweep_confined()`. The host serializes `ResolvedImageContext` (or a per-setup/per-URI `resolved_images` map for sweeps) into `worker_doc` or `spec.json` (`sup.enqueue_run()` and `sup.enqueue_sweep()`) and `ExecutionHandle.metadata`. Inside isolated workers, single-run context flows through `run_file()` and `run_agent()` into `_run_agent()`, `_steps()`, and `RunSpec` (forwarded by both `SingleRunExecutor` and `provui/worker.py:start_run()`). Sweep context flows through `provui/worker.py:_execute_sweep_job()` and `sweep.py:run_sweep()` into `DagRunExecutor`, which forwards each cell's `ResolvedImageContext` to `SingleRunExecutor` directly or inside `cell_payload` to `orchestrator_worker.py` (`kind == "single_run"`) with zero remote registry calls.
   - **Materialization logic in `ImageResolver.ensure_image()`.** For `source.kind == "registry"`, `ImageResolver` checks whether any local daemon image matches `<canonical>@sha256:<digest>`, `<mirror>@sha256:<digest>`, or a `RepoDigests` entry ending in `@sha256:<digest>`. If missing, or if `cosign`/`slsa` verification is required, it runs attestation verification (including `expected_source_commit` for `slsa`, `--certificate-oidc-issuer`, and `--certificate-identity-regexp`) against the canonical ref. It then pulls through allowlisted mirrors or the canonical registry with per-host ephemeral `DOCKER_CONFIG`, checks the resulting digest, and revokes the lease in `finally:`. For `source.kind == "local_daemon"` (`transport: local_only`), it inspects the local Docker daemon and confirms that `image_id` matches `image.yaml`.
4. Inside `run_container_worker()`, verify the local daemon `image_id` and `mounted_source` tree with zero remote registry calls (so `worker_secrets_manager()` inside `--isolated` workers never needs registry credentials), and start the container through `build_docker_run_command()` with `--pull=never` and the verified `image_resolved_ref` or `image_id`.

### 8.2 `code+pkg://` integration

Update `ContainerRuntime` in `packages/provrun/src/provrun/code_pkg.py` and every preflight and runtime call site:

- Allow `runtime.container.image` to hold either a canonical `image://...` URI (with optional `?at=commit:`, `?at=stage:`, or `?at=sha256:`) or, for backwards compatibility, a raw OCI image string.
- Preserve omitted `user` and `attestation` as `None` on `ContainerRuntime` so `code.yaml` inherits those fields from `image.yaml` when omitted (defaulting to `"1000:1000"` and `"mounted_source"` only for legacy raw-string `code.yaml` files). Resolve `image://` into effective non-`None` `(user, attestation, digest, source.ref)` before reaching `docker_orchestrator.py` and `worker.py`.
- When `code.yaml` explicitly specifies `user` or `attestation` alongside an `image://` URI, `strict` mode requires `user` to match `image.yaml` (and remain non-root with `uid != 0 and gid != 0`) and requires `attestation` to be at least as strong as `image.yaml` under the total order `none < mounted_source < cosign == slsa`.
- Update `verify_container_attestation()` in `packages/provrun/src/provrun/docker_orchestrator.py` to fail closed on `"none"` or any unrecognized attestation kind in `strict` mode, support `--certificate-identity-regexp` and `--certificate-oidc-issuer`, and accept an explicit `env` (for ephemeral `DOCKER_CONFIG`).
- Resolve `image://` into effective container fields before digest, registry, and mount checks at every call site. Those sites are `cli.py` (`_dry_run_preflight`), `runner.py` (`preflight_isolated_run` and `_run_agent`), `executors.py`, `sweep.py` (`_find_existing_cell_run` gap-fill), `provui/worker.py` (`mounted_source` staging), and `docker_orchestrator.py` (`_validate_plan` and `run_container_worker`).
- Keep raw OCI image strings valid in `dev` and reject them when `ProfilePolicy.require_cataloged_images` is `true` (default `false` initially for non-breaking rollout, opt-in `true` for strict profiles once examples migrate).

### 8.3 `ProfilePolicy` extensions (`packages/provevi/src/provevi/profiles.py`)

All five new fields (`allowed_images`, `allow_external_images`, `allowed_image_sources`, `require_cataloged_images`, `image_auto_register`) live under the `execution:` section of `profile.yaml`, alongside the existing `execution.allowed_image_registries` field (six image-policy fields in total). Because `compile_profile_policy(source, *, profile_pin=None)` runs without an `env` or `mode` argument, omitted fields stay `None` on `ProfilePolicy` and resolve against the explicit `mode` argument inside `check_image(..., mode=...)` so existing `staging` and `prod` profiles that omit new keys stay fail-closed.

Update `resolve_profile()` (including the `sec not in merged` branch when a parent profile omits the entire `execution:` section, matching the `access.allowed_cross_env_mcps` guard), `_deep_merge_section()`, and `_check_control_loosening()` under `override_policy: strict`. All three checks cover the five new fields and compare omitted parent keys against their restrictive `strict` defaults (`allow_external_images=False`, `image_auto_register=False`, `allowed_image_sources=("registry",)`), preventing a child profile from silently enabling external images, auto-registration, or `local_daemon`. Also update `ProfilePolicy.check_code_pkg(..., image=...)` to receive the resolved `source.ref` (not a raw `image://` URI) and match `allowed_image_registries` prefixes strictly on `/`, `:`, or `@` boundaries.

| `execution:` field | Status | Effective default when omitted (`lenient` / `dev`) | Effective default when omitted (`strict` / `staging`, `prod`) | Behavior |
|---|---|---|---|---|
| `allowed_images` | New | `[]` (unrestricted) | `[]` (unrestricted unless set) | Segment-aware glob allowlist on `image://` URIs (supporting optional `?at=` matching as in `_model_matches_entry`). Own wildcards (`*` / `**`) never match `/ext/`. |
| `allow_external_images` | New | `true` | `false` | Hard deny on all `ext/` URIs when `false`, even if `allowed_images` has wildcards. |
| `allowed_image_sources` | New | `["registry", "local_daemon"]` | `["registry"]` | Blocks `local_daemon` (and later `unregistry`) images in `staging` and `prod`. |
| `allowed_image_registries` | Existing (updated) | `[]` | `[]` (explicit list recommended) | Enforced on `source.ref`, `source.registry`, and every `source.mirrors` / config mirror candidate, matching on `/`, `:`, or `@` boundaries. |
| `require_cataloged_images` | New | `false` | `false` (opt-in `true`) | Rejects raw OCI image strings in `code.yaml` and CLI flags when `true`. |
| `image_auto_register` | New | `true` | `false` | Controls on-the-fly catalog minting on miss. |

### 8.4 Evidence fields in `provevi`

`provevi` `EVENT_TYPES` (`packages/provrun/src/provrun/evidence.py`) uses `run_created` at run open and `sandbox_started` once `InProcessBackend._supervise()` starts. Because `ImageResolver.ensure_image()` runs host-side before `InProcessBackend._supervise()`, image provenance splits cleanly across those two existing events:

- **On `run_created`** (static resolved catalog provenance, known at run open):
  - `image_uri`: pinned `image://...?at=commit:<sha>` (when cataloged)
  - `image_yaml_sha256`: SHA-256 of the committed `image.yaml` bytes
  - `image_source_kind`: `registry` or `local_daemon`
  - `image_digest`: pinned OCI manifest digest (`sha256:...`)
  - `admission_checks`: hook verdicts recorded on the admitted `image.yaml`
- **On `sandbox_started`** (runtime pull, inspect, and verification provenance, passed through `RunSpec` into `InProcessBackend._supervise()`):
  - `image_resolved_ref`: actual registry or mirror `RepoDigest` pulled (for example `mirror.gcr.io/library/python@sha256:...`)
  - `image_id`: local Docker daemon image ID executed (`sha256:...`)
  - `attestation_verified`: boolean plus attestation method
  - `registry_lease_id`: redacted `SecretLease.lease_id` (never the token)

Add `runs_of_image(image_uri, *, image_digest=None, org=None, env=None)` to `QueryableEvidenceStore` (`packages/provevi/src/provevi/store.py`) and `SqliteStore` (`packages/provevi/src/provevi/sqlite.py`) so `/api/v1/images/detail` in `provui` queries linked runs through the store interface without raw SQL. Require `org` and `env` scoping on `image_digest` fallback matches (matching `runs_of_model()`) so tenants or environments sharing a common digest such as `python:3.13-slim` stay isolated.

## 9. CLI, `provui` `/images` page, and documentation

### 9.1 CLI (`provr images` and `provr run`)

Add an `images` command group under `provr` (`packages/provrun/src/provrun/cli.py`), and allow `provr run --container-image` (and `RuntimeConfig.image`) to accept `image://` URIs alongside raw OCI refs:

- `provr images list [--origin own|ext] [--env ENV] [--kind KIND]`
- `provr images show <image-uri>`
- `provr images register <image-uri> --from-registry <raw-ref> [--mirror <mirror-ref> ...] [--kind KIND] [--user UID:GID]` (resolves current `@sha256:` through `SecretsManager`, runs `admit` hooks, and commits `image.yaml`)
- `provr images register <image-uri> --from-local <local-ref> [--kind KIND] [--source-code <code-pkg-uri>] [--base-image <image-uri>]`
- `provr images import <raw-ref> --org ORG --domain DOMAIN --env ENV` (auto-translates to an `ext/...` URI, resolves `@sha256:`, admits, and commits)
- `provr images refresh <image-uri>` (re-queries the upstream tag and commits a new `image.yaml` revision if the `@sha256:` digest changed)
- `provr images uri <raw-ref> --org ORG --domain DOMAIN --env ENV` (prints the canonical `ext/...` URI without writing)

### 9.2 `provui` `/images` catalog page

Add backend endpoints and a frontend page in `provui` that follow the `/models`, `/agents`, and `/code` registry views:

- **API endpoints** (`packages/provui/src/provui/catalog_api.py`):
  - `GET /api/v1/images` (filterable by `origin`, `env`, `kind`, `source_kind`)
  - `GET /api/v1/images/detail?uri=...` (returns parsed `image.yaml`, commit history, active stage pointers, lineage links, admission checks, and recent runs from `evidence.db` that reference `image_uri` or `image_digest`)
  - `POST /api/v1/images/register` and `POST /api/v1/images/refresh` (CSRF-guarded and profile-gated, matching other catalog write endpoints)
- **Frontend page** (`packages/provui/frontend/`):
  - Top-level **Images** catalog tab (`/images`) with Own and External badges, kind, source (`registry` or `local_daemon`), copyable `@sha256:` digest, attestation and admission status, clickable `base_image` and `source_code` links, stage badges (`active`, `canary`), and linked run history.

### 9.3 User documentation

Part 1 adds and updates user-facing docs on the `smalldocs` site:

- New page `docs/images.md` (added to `docs/_smalldocs.yml`) covering `image://` URIs (own vs `ext/`), `env` vs `commit:` vs `stage:` vs `sha256:`, `registries:` config with Docker Hub and mirrors, admission hooks, and `code+pkg://` integration. It includes `provr images` examples with real command output and a documented doc/question eval sweep example that runs through the Docker executor in both CLI `provr sweep` and `provui` web sweeps.
- Updates to `docs/nouns-and-uris.md`, `docs/reference.md`, `docs/provui.md`, and `docs/api/index.md`.

## 10. Scope

### In scope (Part 1)

- `provcat.images` (`image.yaml` schema, validation, own vs `ext/` URI grammar, `canonicalize_external_image_uri`, CRUD, discovery with `max_depth=16`) and `schemes.image` config.
- `provcat.uri` `?at=sha256:<64-hex>` selector parsing and `read_image()` / `ResourceBroker` digest pin matching.
- Tenant-scoped `registries:` section in `provcat.config` (YAML and etcd, tenant-isolated in `view(cfg, None)`), plus `image://` stage target validation (`commit:` only).
- `admit` middleware spot in `provcat.hooks` (`provcat.image_basic_gate` in `provcat`; `provrun.image_registry_gate` and `provrun.image_attestation_gate` in `provrun`).
- `SecretsManager.revoke()` and `ChainedSecretsManager.revoke()` cleanup for ephemeral `DOCKER_CONFIG` directories.
- Docker Hub and generic OCI token auth (`env:`, `local-vault:`, `auth-file:`), digest-verified mirror fallback with per-host `DOCKER_CONFIG`, local `registry:2` integration tests, and `local_daemon` (`local_only`).
- `Broker.authorize_container_image()`, pre-start `ImageResolver`, `--pull=never` with verified `RepoDigest`/`image_id` in `LocalDockerOrchestrator`, `code+pkg://` `image://` support, `ProfilePolicy` image rules (including `image_auto_register` and `_check_control_loosening`), and `provevi` `run_created`/`sandbox_started` evidence fields.
- `provr images` CLI, `provui` `/images` API and UI page, and `docs/images.md`.

### Out of scope (deferred to Spec 2: `internal_docs/image-distribution-spec.md`)

- Cloud `role:` token-exchange implementations. That includes Azure Container Registry (`role:azure-acr/<host>` through Entra ID `/oauth2/exchange`), Google Artifact Registry (`role:gcp-gar/<location>` through ADC `oauth2accesstoken`), and AWS ECR (`role:aws-ecr/<region>`).
- Uncloud `unregistry` (`docker-pussh` and ephemeral containerd OCI endpoint over SSH) for `RemoteSshDockerOrchestrator`.
- Catalog-stored `oci_layout` bundles staged through `NodeBlobCache` for NAT-isolated Step 6 `provrun-worker` daemons.
- External vulnerability scanner hook packages (Trivy, Grype), `provc config set stage` admission hook plumbing, and data-ingestion PII/schema admission hooks (all plug into the `admit` spot defined here).

## 11. Implementation plan and acceptance criteria

Part 1 lands in four focused PRs while Spec 2 is drafted in parallel:

1. **PR A (`provcat` foundation).** Add `provcat.uri` `sha256:` selector support, `provcat.images` schema, URI validation, and CRUD, add the tenant-isolated `registries:` config section (YAML and etcd) and `schemes.image`, and add the `provcat.hooks` `admit` spot with `provcat.image_basic_gate` and unit tests.
2. **PR B (`provrun` and `provevi` runtime).** Implement `SecretsManager.revoke()` / `ChainedSecretsManager.revoke()`, `ProfilePolicy` image rules and loosening checks, `Broker.authorize_container_image()`, and `ImageResolver` with per-host ephemeral `DOCKER_CONFIG`. Add Docker Hub, mirror, and local `registry:2` pulls, `docker run --pull=never` with verified `RepoDigest`/`image_id`, `code+pkg://` `image://` support, `verify_container_attestation()` fail-closed hardening, and `provevi` `run_created`/`sandbox_started` evidence fields.
3. **PR C (CLI and examples).** Add `provr images` subcommands and `provr run --container-image image://...` support, migrate `examples/benefits_navigator` and `examples/financial_analysis` to cataloged `image://` references (keeping raw-string compatibility tests), and add a Docker `code+pkg://` + `image://` doc/question eval sweep example under `examples/financial_analysis/manifests/` exercised by both CLI `provr sweep` and `provui` web sweep tests.
4. **PR D (`provui` and docs).** Lift the temporary `code+pkg://` sweep restriction in `provui` (`eval_api.py` and `provui/worker.py`) with full `on_code_source_uri` and `on_image_uri` RBAC and confinement checks. Add `/api/v1/images` endpoints and the `/images` frontend page, write `docs/images.md` with the documented Docker eval sweep example and real output, and pass `smalldocs` and `nossaifd` verification.

Acceptance criteria for Part 1 completion:

- `canonicalize_external_image_uri()` deterministically converts Docker Hub official, legacy Docker Hub (`index.docker.io`), user-namespaced, MCR, and custom-host refs into valid `image://.../ext/...` URIs, preserves valid OCI tag characters, and rejects traversal or flag injection.
- Own `image://org/domain/env/<name>` rejects `ext` as `<name>` and enforces strict naming.
- `view(cfg, None)` preserves per-tenant `registries:` across multiple tenants without colliding on shared hostnames such as `docker.io`.
- `ProfilePolicy` `allowed_images` keeps own `*` patterns disjoint from `ext/*`, treats `allow_external_images: false` as a hard deny, blocks `image_auto_register` and `local_daemon` in `strict` mode, and enforces `_check_control_loosening()`.
- `ImageResolver` pulls authenticated images from a live local `registry:2` test container through `SecretsManager` and per-host `0o600` `DOCKER_CONFIG` and rejects digest mismatches. It also checks mirror fallback by digest without leaking Hub credentials to mirrors, starts containers with `--pull=never`, never mutates `~/.docker/config.json`, and deletes temp auth dirs on `revoke()`.
- `admit` hooks execute in middleware order via `next(req)`, block disallowed images with `AccessDenied`, and stamp passing verdicts onto committed `image.yaml` manifests.
- `provui` `/images` displays own and external images with digest, lineage, admission status, stage pointers, and linked runs.
- A Docker `code+pkg://` and `image://` doc/question eval sweep example passes in both CLI `provr sweep` and `provui` web sweeps, and `docs/images.md` documents it with real output.
- `just check`, `smalldocs render docs --strict`, and `smalldocs check docs` exit 0.

## 12. References

- [System Nouns, URI Grammars, Resolution, and Local Folder Commits](nouns-and-uris-spec.md)
- [Execution orchestrator and containerized runtime architecture spec](execution-runtime-architecture-spec.md)
- [Spec 1 - `code+pkg://` packaging and meta-harness orchestration](code-and-meta-harness-execution-spec.md)
- `packages/provcat/src/provcat/mcp.py` (catalog manifest blueprint)
- `packages/provcat/src/provcat/hooks.py` (catalog lifecycle hook pipeline)
- `packages/provcat/src/provcat/config.py` (tenant-scoped config sections and reserved names)
- `packages/provcat/src/provcat/discover.py` (manifest folder discovery depth)
- `packages/provrun/src/provrun/code_pkg.py` (`ContainerRuntime` and `CodeManifest`)
- `packages/provrun/src/provrun/docker_orchestrator.py` (`LocalDockerOrchestrator` and `verify_container_attestation`)
- `packages/provrun/src/provrun/secrets.py` (`SecretsManager`, `ChainedSecretsManager`, and `SecretLease`)
- `packages/provrun/src/provrun/access.py` (`Broker`, `ResourceBroker`, and `_ProfileBoundBroker`)
- `packages/provevi/src/provevi/profiles.py` (`ProfilePolicy` and `_check_control_loosening`)
- `docs/nouns-and-uris.md` and `docs/design.md` (`env`, `commit:`, and `stage:` semantics)
