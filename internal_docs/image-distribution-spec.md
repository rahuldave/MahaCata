# Spec 2: Image distribution transports and admission gates

## Summary

This specification extends [Spec 1](image-catalog-spec.md) with four distribution and governance layers for cataloged container images (`image://`). It defines passwordless cloud registry token exchange under `role:` in `provrun.secrets` and delta SSH image push with Uncloud `unregistry`. It also defines catalog-stored Open Container Initiative (`oci_layout`) image bundles staged through `NodeBlobCache`, plus external admission scanner, stage promotion, and data admission gates on `provcat.hooks`.

Every addition plugs into Spec 1's `image.yaml` manifest, `ImageResolver`, `SecretsManager`, `ProfilePolicy`, and `provcat.hooks` `admit` spot. Only the host control plane holds cloud credentials, SSH keys, and catalog write tokens, so untrusted agent containers stay isolated with zero ambient secrets.

## 1. Problem statement

Spec 1 establishes the `image://` catalog noun, Docker Hub and generic OCI registry authentication, digest-verified mirrors, and local daemon execution (`transport: local_only`). Five operational gaps remain for multi-cloud, remote VM, and regulated deployments.

1. **No passwordless cloud registry auth.** `VALID_CREDENTIAL_SCHEMES` in `packages/provrun/src/provrun/secrets.py` lists `role:`, yet no `SecretsManager` backend handles it. Teams on Azure, Google Cloud, or AWS must fall back to static tokens or ambient CLI logins.
2. **Slow local-to-remote image delivery.** Remote Linux and cloud VMs under `RemoteSshDockerOrchestrator` cannot use `transport: local_only`. Pushing multi-gigabyte builds with `docker save | ssh docker load` resends unchanged base layers, while routing dev builds through a cloud registry adds latency and fails in air-gapped networks.
3. **No registry-free staging for outbound-only workers.** Step 6 `provrun-worker` daemons run on outbound-only or Network Address Translation (NAT) isolated VMs with no inbound SSH and often no registry access. `RemoteStagingTransport` in `packages/provrun/src/provrun/staging_transport.py` stages only `("input", "skill", "context_pack")` with a 512 MiB `max_blob_bytes` cap, and `GcsStore` and `AzureStore` do not yet implement `issue_presigned_read()`.
4. **No scanner or stage promotion gates.** Spec 1 defines `provcat.hooks` `admit` for `write_image()`, yet external vulnerability scanners and Software Bill of Materials (SBOM) generators have no standard hook contract. In addition, `provc config set stage` (`packages/provcat/src/provcat/cli.py`) and `POST /api/v1/catalog/elements` with `kind="stage"` (`packages/provui/src/provui/catalog_api.py`) write `stages:` directly to `ConfigSource` without running `admit` hooks.
5. **No uniform admission contract for datasets.** Data ingestion (`data://` and `data+table://`) has no shared `admit` contract for personally identifiable information (PII), schema, or license checks before commits become visible.

## 2. `ImageDistributionTransport` interface and `image.yaml` extensions

To keep `LocalDockerOrchestrator`, `RemoteSshDockerOrchestrator`, and Step 6 `provrun-worker` daemons decoupled from individual delivery protocols, `ImageResolver` delegates materialization to a pluggable transport interface.

### 2.1 `ImageDistributionTransport` contract

Add `ExecutionTarget`, `ImageMaterializationContext`, `MaterializedImage`, and `ImageDistributionTransport(ABC)` in `packages/provrun/src/provrun/image_transports.py`, re-exported from `packages/provrun/src/provrun/image_resolver.py`:

```python
@dataclass(frozen=True)
class ExecutionTarget:
    """Where the container will run and which runtime platform it expects."""

    kind: str  # "local_docker" | "remote_ssh" | "remote_worker"
    platform: str = "linux/amd64"  # Target OCI platform (os/arch)
    ssh_host: str | None = None  # Validated SSH host alias for remote_ssh targets
    docker_bin: str = "docker"  # Local docker CLI path


@dataclass(frozen=True)
class ImageMaterializationContext:
    """Host-side or worker-daemon inputs required by an ImageDistributionTransport."""

    catalog: Catalog | None  # Control-plane Catalog (None on credential-free workers)
    secrets_manager: SecretsManager | None
    policy: ProfilePolicy | None
    mode: str  # "lenient" | "strict"
    target: ExecutionTarget
    execution_id: str
    run_id: str
    node_cache: NodeBlobCache | None = None
    staging_transport: RemoteStagingTransport | None = None
    unregistry_image_ref: str | None = None  # Operator-pinned @sha256: helper ref


@dataclass(frozen=True)
class MaterializedImage:
    """Verified image delivery output folded into Spec 1's ResolvedImageContext."""

    image_resolved_ref: str  # Verified runnable ref (RepoDigest, manifest digest, or image_id)
    image_id: str  # Verified OCI config digest (sha256:<64-hex>)
    digest: str | None  # Verified OCI manifest or index digest (sha256:<64-hex>)
    transport_name: str  # "registry" | "local_only" | "unregistry" | "oci_layout"
    role_provider: str | None = None
    oci_layout_tree_digest: str | None = None
    ephemeral_remote_tag: str | None = None  # Optional temp tag untagged after container exit
    cache_hit_blobs: int = 0
    downloaded_blobs: int = 0
    delta_bytes_transferred: int = 0
    storage_driver_warning: str | None = None


class ImageDistributionTransport(ABC):
    """Transport that materializes an admitted image.yaml and tears down session resources."""

    name: str

    @abstractmethod
    def supports(self, manifest: ImageManifest, *, target: ExecutionTarget) -> bool: ...

    @abstractmethod
    def ensure_present(
        self,
        manifest: ImageManifest,
        lease: SecretLease | None,
        *,
        context: ImageMaterializationContext,
    ) -> MaterializedImage: ...
```

Session teardown (ephemeral `DOCKER_CONFIG`, SSH tunnels, and temporary `unregistry` helper containers) runs inside `ensure_present()` `finally:` blocks, `SecretsManager.revoke()`, and orchestrator `reconcile()`. Any remote ephemeral tag (`ephemeral_remote_tag`) stays live until `RemoteSshDockerOrchestrator` finishes the container run and untags it afterward. `ImageResolver.ensure_image()` merges `MaterializedImage` with catalog metadata (`image_pinned_uri`, `image_yaml_sha256`, `attestation_verified`, `registry_lease_id`) into Spec 1's `ResolvedImageContext`, which serializes into `spec.json`, `worker_doc`, and `RunSpec`.

Four transports register inside `ImageResolver`:

| Transport | `source.kind` | `source.transport` | Where it executes |
|---|---|---|---|
| `RegistryPullTransport` (Spec 1 + Section 3) | `registry` | `null` | Host control plane (`LocalDockerOrchestrator`), remote SSH runner (`RemoteSshDockerOrchestrator`), or `provrun-worker` |
| `LocalDaemonTransport` (Spec 1) | `local_daemon` | `local_only` (or `null`) | Host control plane (`LocalDockerOrchestrator`) |
| `UnregistrySshTransport` (Section 4) | `local_daemon` | `unregistry` | Host control plane pushing over SSH to remote VM (`RemoteSshDockerOrchestrator`) |
| `OciLayoutCacheTransport` (Section 5) | `oci_layout` | `null` | Local host (`LocalDockerOrchestrator`), or remote SSH runner / `provrun-worker` from control-plane `StagingEntry` |

```mermaid
flowchart LR
    IR["ImageResolver (host control plane)"] --> R["RegistryPullTransport (Spec 1 + cloud role:)"]
    IR --> L["LocalDaemonTransport (local_only)"]
    IR --> U["UnregistrySshTransport (SSH + containerd.sock)"]
    IR --> OM["build_oci_layout_staging_manifest (control plane)"]
    OM --> O["OciLayoutCacheTransport (local or remote NodeBlobCache)"]
    R --> D["docker run --pull=never"]
    L --> D
    U --> D
    O --> D
```

The diagram above shows how `ImageResolver` selects one transport for an admitted `image.yaml` manifest and produces a verified image for `docker run --pull=never`. For remote VMs, the control plane builds an `oci_layout` staging manifest and hands it off to a remote runner or `provrun-worker` daemon.

### 2.2 Backward-compatible `image.yaml` extensions (`provcat.image/v1`)

Spec 2 extends `ImageSource` in `packages/provcat/src/provcat/images.py` without breaking any Spec 1 manifest.

- **`source.kind`** accepts `"registry"`, `"local_daemon"`, or `"oci_layout"`.
- **`source.transport`** must be `null` for `"registry"` and `"oci_layout"`. For `"local_daemon"`, it accepts `"local_only"` or `"unregistry"`, and `null` defaults to `"local_only"` for Spec 1 compatibility.
- **`source.layout_uri`** (required when `source.kind == "oci_layout"`) names a pinned `provcat` folder URI (`data://...?at=commit:...` or store-pinned folder) containing an OCI Image Layout (`oci-layout`, `index.json`, and `blobs/sha256/*`).
- **`source.platform`** (optional, valid for `oci_layout` and `registry`) names one preferred OCI platform such as `linux/amd64` or `linux/arm64`. When `manifest.platforms` is non-empty, `source.platform` must appear in `manifest.platforms`. If `source.platform` is omitted, `ImageResolver` uses `ExecutionTarget.platform`.

Validation in `parse_image_manifest()` rejects unknown keys, requires `digest` (`^sha256:[0-9a-f]{64}\Z`) for `oci_layout`, and forbids raw secret key names in `source` and `attestation`. Workload `image.yaml` manifests do not contain operator-level helper image pins such as the `unregistry` container image (Section 4.3).

## 3. Cloud `role:` token exchange in `provrun.secrets`

Spec 1 reserves `role:` in `VALID_CREDENTIAL_SCHEMES` (`packages/provrun/src/provrun/secrets.py`) and uses host-side `SecretLease` objects to build ephemeral per-host `DOCKER_CONFIG` files. Spec 2 implements passwordless `role:` token exchange for Azure Container Registry (ACR), Google Artifact Registry (GAR), and Amazon Elastic Container Registry (ECR).

### 3.1 Canonical `role:` URI grammar and validation

To preserve `provcat`'s zero dependency on `provrun` (`packages/provcat/pyproject.toml`), pure-stdlib `parse_role_ref(ref)` and `validate_registry_role_binding(host, ref)` live in `packages/provcat/src/provcat/config.py` (or `provcat.images`) and are re-exported from `packages/provrun/src/provrun/secrets.py`.

`parse_credential_ref()` splits a reference into `("role", target)`. `parse_role_ref(ref)` validates `target` against the canonical form below:

```text
role:<provider>/<scope_target>[?<key>=<value>&...]
```

Validation rules applied before any network or SDK call:

1. Reject leading or trailing whitespace, control characters, path traversal (`..`), fragments (`#`), and duplicate or unknown query keys. Reject `@` in `<scope_target>` (blocking userinfo smuggling in host positions) while permitting `@` inside the validated `?impersonate=<sa-email>` query parameter for GAR.
2. Require `<provider>` to be one of `azure-acr`, `gcp-gar`, or `aws-ecr`. Any other prefix raises `SecretError` (or `ConfigError` during config validation) immediately.
3. Validate `<scope_target>` and every query parameter against provider-specific allowlist patterns so cloud identity tokens go only to allowed registry hosts.

| Provider | Canonical URI form | `<scope_target>` validation | Docker auth username | Max provider TTL |
|---|---|---|---|---|
| Azure Container Registry | `role:azure-acr/<registry-host>[?tenant=<tid>&repository=<repo>]` | `^[a-z0-9][a-z0-9-]{3,48}[a-z0-9]\.(?:azurecr\.io\|azurecr\.cn\|azurecr\.us\|azurecr\.de)\Z` | `00000000-0000-0000-0000-000000000000` | `aad_token.expires_on` (up to 3600 s) |
| Google Artifact Registry | `role:gcp-gar/<location>[?impersonate=<sa-email>]` | `^(?:[a-z]+-[a-z]+[0-9]+\|[a-z]+)-docker\.pkg\.dev\Z` or `^(?:(?:us\|eu\|asia)\.)?gcr\.io\Z` | `oauth2accesstoken` | 3600 s (60 min OAuth2 token) |
| AWS ECR | `role:aws-ecr/<region>[?account=<12-digit-id>&role_arn=<arn>]` | `^[a-z]{2,8}(?:-[a-z]+)+-\d+\Z` | `AWS` | 43200 s (12 h auth token) |

### 3.2 Provider exchange protocols

Every provider runs on the host control plane only. Add optional extras `azure = ["azure-identity>=1.27.0"]` and `gcp = ["google-auth>=2.35.0", "requests>=2.32.0"]` to `packages/provrun/pyproject.toml` (AWS uses `boto3`, already in `provcat`), and import cloud SDKs lazily inside `resolve()`. Each manager accepts an injectable factory for offline unit tests, as `AzureKeyVaultSecretsManager(client_factory=...)` does.

#### Azure Container Registry (`AzureAcrRoleSecretsManager`)

1. Validate optional `tenant=<tid>` against `^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\Z` and normalize lowercase. Call `DefaultAzureCredential().get_token("https://containerregistry.azure.net/.default", tenant_id=tid)` (omitting `tenant_id` when unset).
2. Decode the AAD JWT payload `tid` claim without logging the token. If `tenant=` was specified, verify that the decoded `tid` claim matches `tenant=` and fail closed with `SecretError` on mismatch. Record `aad_token.expires_on` as the baseline `provider_expiry`, because ACR `/oauth2/exchange` returns no `expires_in` field.
3. Send `POST https://<registry-host>/oauth2/exchange` over verified HTTPS with redirects disabled and `Content-Type: application/x-www-form-urlencoded`. Pass `grant_type=access_token`, `service=<registry-host>`, `tenant=<tid>`, and `access_token=<aad_jwt>`, and parse `refresh_token` from the JSON response.
4. Return a `SecretLease` with `env_vars={"DOCKER_AUTH_USERNAME": "00000000-0000-0000-0000-000000000000", "DOCKER_AUTH_PASSWORD": refresh_token}` and `metadata={"provider": "azure-acr", "registry_host": host, "auth_mode": "basic", "provider_expires_at": ...}`. `ImageResolver` writes `"auth": base64("00000000-0000-0000-0000-000000000000:<refresh_token>")` into the host's ephemeral `DOCKER_CONFIG` `config.json` for `docker pull` and `cosign`.
5. Use `AzureAcrRoleSecretsManager.exchange_repo_access_token(lease, repository)` for direct OCI v2 HTTP manifest reads (`provr images register` or `refresh`), or when `repository=<repo>` (`^[a-z0-9]+(?:[._/-][a-z0-9]+)*\Z`) is configured for narrow registry reads. It sends `POST https://<registry-host>/oauth2/token` over verified HTTPS with redirects disabled, with `grant_type=refresh_token`, `service=<registry-host>`, `scope=repository:<repo>:pull`, and `refresh_token=<acr_refresh_token>`. It returns a narrower bearer `SecretLease` (`DOCKER_BEARER_TOKEN`, `auth_mode="bearer"`, `scope=f"repository:{repo}:pull"`) with `provider_expiry = min(aad_token.expires_on, now + expires_in)`. Docker CLI `docker pull` relies on `refresh_token` in `config.json` rather than a static bearer token. For `docker pull`, Entra ID and ACR ABAC repository permissions enforce repository pull restriction rather than client-side `repository=` query parameters.
6. Run `/oauth2/exchange` per `resolve()` by default. If an operator turns on in-memory caching for high-throughput sweeps, reference-count active `lease_id`s per cache entry so revoking one lease does not evict a token that backs a live sibling lease.

#### Google Artifact Registry (`GcpGarRoleSecretsManager`)

1. Default the OAuth2 scope to least-privilege read-only `https://www.googleapis.com/auth/cloud-platform.read-only`, and permit `https://www.googleapis.com/auth/cloud-platform` only through an explicit manager opt-in for write operations. Google Artifact Registry (`<region>-docker.pkg.dev`) enforces `artifactregistry.repositories.downloadArtifacts` over the Artifact Registry API, which rejects storage-only `devstorage.read_only` tokens with HTTP `403 Forbidden`. Load Application Default Credentials (ADC) or Workload Identity with `google.auth.default(scopes=scopes)`.
2. If `impersonate=<sa-email>` is present, validate it against `^[a-z0-9-]+@[a-z0-9][a-z0-9.-]*[a-z0-9]\.iam\.gserviceaccount\.com\Z`. That validation rejects `..` and supports domain-scoped GCP project IDs such as `sa@proj.example.com.iam.gserviceaccount.com`. Wrap source credentials with `google.auth.impersonated_credentials.Credentials` using `target_scopes=scopes` and `lifetime=max(120, min(ttl_seconds + 60, 3600))` so the 60-second safety margin leaves `ttl_seconds` usable even at minimum `ttl_seconds=60`.
3. Call `credentials.refresh(google.auth.transport.requests.Request())` to get a fresh OAuth2 access token (`credentials.token`) and its `credentials.expiry` timestamp.
4. Bind `DOCKER_AUTH_USERNAME = "oauth2accesstoken"` and `DOCKER_AUTH_PASSWORD = credentials.token`, scoped only to `<location>` (`<region>-docker.pkg.dev` or `gcr.io`).

#### AWS Elastic Container Registry (`AwsEcrRoleSecretsManager`)

1. Construct a `boto3` session (or use the injected `client_factory`). If `role_arn` is present (validated against `^arn:aws(?:-[a-z]+)?:iam::\d{12}:role/[A-Za-z0-9+=,.@/_-]{1,512}\Z`), call `sts.assume_role(RoleArn=role_arn, RoleSessionName=f"mahacata-{lease_id}", DurationSeconds=max(900, min(ttl_seconds, 3600)))` so `RoleSessionName` always satisfies AWS STS ASCII rules (`^[\w+=,.@-]{2,64}\Z`).
2. Call `ecr.get_authorization_token()` in `<region>`. Pass `registryIds=[account]` whenever `account` (`^\d{12}\Z`) is specified, with or without `role_arn` (for example when assuming a role in account B to pull from an ECR registry in account A).
3. Base64-decode `authorizationData[0]["authorizationToken"]`, split once on `":"`, and verify that the username equals `"AWS"`.
4. Parse `proxyEndpoint` and verify its host matches `^\d{12}\.dkr\.ecr(?:-fips)?\.<region>\.amazonaws\.(?:com|com\.cn|eu)\Z` (and matches `<account>` when `account` was passed, plus the configured `registries.<host>` in `ImageResolver`). Bind username `"AWS"`, decoded password, and `expiresAt` (up to 12 hours).

### 3.3 Registration and security invariants for `role:` managers

The three managers integrate into `packages/provrun/src/provrun/secrets.py` alongside `LocalEnvSecretsManager`, `LocalEncryptedSecretsManager`, and `AzureKeyVaultSecretsManager`.

- **Registration in `default_secrets_manager()`.** Append `AzureAcrRoleSecretsManager`, `GcpGarRoleSecretsManager`, and `AwsEcrRoleSecretsManager` to the list passed into `ChainedSecretsManager`, and add optional factory kwargs (`azure_acr_factory`, `gcp_gar_factory`, `aws_ecr_factory`) for tests.
- **Worker, `ModelEndpoint`, and `mcp://` isolation.** `worker_secrets_manager()` keeps `restrict_to_preleased=True` and never registers any cloud `role:` manager. Normalize whitespace and scheme case through `parse_credential_ref()` inside `_check_credential_ref()` and reject `role:azure-acr/`, `role:gcp-gar/`, and `role:aws-ecr/` inside `ModelEndpoint` (`packages/provrun/src/provrun/models.py`), `McpAuthConfig` (`packages/provcat/src/provcat/mcp.py`), `Broker.authorize_model()`, `Broker.authorize_mcp(..., credential_ref=None)` (keeping `credential_ref` optional for existing pre-read callers), `mcp_gateway.py`, and `RuntimeConfig.credential_refs`. Also make all three cloud `role:` managers reject any non-`None` `target_env` override with `SecretError`, and add `"DOCKER_AUTH_USERNAME"`, `"DOCKER_AUTH_PASSWORD"`, `"DOCKER_BEARER_TOKEN"`, and `"DOCKER_CONFIG"` to `_NEVER_FORWARD_ENV_KEYS` in `packages/provrun/src/provrun/orchestrator.py`. Those guards prevent `build_worker_env()` and `mcp_gateway.py` from forwarding cloud registry leases into subprocess workers, `PROVRUN_LEASED_REFS`, or outbound MCP headers.
- **Lease TTL bounds.** Enforce `ttl_seconds >= 60` for `role:` refs (default `900` seconds). Compute `effective_expiry = min(now + ttl_seconds, provider_expiry - 60s)`. If the upstream token has fewer than 60 seconds left, refresh once or raise `SecretError` rather than issuing an already-expiring lease.
- **Redaction invariants.** Credentials live only in `SecretLease.env_vars`, never in `metadata`. `SecretLease.__repr__()` and `SecretLease.redacted_dict()` never expose `env_vars` values. Every HTTP error handler and SDK `except` wrapper strips response bodies and raw tokens before raising `SecretError`.
- **Thread-safe `revoke()` cleanup.** Move ephemeral `DOCKER_CONFIG` directory tracking and revoked `lease_id` tracking onto base `SecretsManager` guarded by a `threading.Lock`. The base class covers every backend (`env:`, `local-vault:`, `auth-file:`, `azure-kv:`, and `role:`). When `revoke(lease)` runs, it checks that each tracked directory is not a symlink and starts with the `mc-docker-auth-` temp prefix. It then removes the directory recursively with `shutil.rmtree`, which also removes auxiliary files such as `features.json` or `contexts/` written by `docker` or `cosign`. It also drops any non-shared token cache entry and records `lease.lease_id` as revoked without mutating the frozen `SecretLease`. `ChainedSecretsManager.revoke(lease)` calls `mgr.revoke(lease)` idempotently across all managers matching `lease.backend` or tracking `lease.lease_id`.

### 3.4 Integration with Spec 1 tenant-scoped `registries:` config

Cloud `role:` refs plug into Spec 1's tenant-scoped `registries:` section in `provcat.yaml` or etcd:

```yaml
tenants:
  acme:
    registries:
      myorg.azurecr.io:
        credential_ref: role:azure-acr/myorg.azurecr.io?tenant=11111111-2222-3333-4444-555555555555
      us-central1-docker.pkg.dev:
        credential_ref: role:gcp-gar/us-central1-docker.pkg.dev?impersonate=puller@acme-prod.iam.gserviceaccount.com
      123456789012.dkr.ecr.us-east-1.amazonaws.com:
        credential_ref: role:aws-ecr/us-east-1?account=123456789012
```

Four checks prevent cross-registry leaks and multi-tenant IAM confusion:

1. **No `role:` inside workload `image.yaml`.** Amending Spec 1 Section 5.2, `parse_image_manifest()` and `provcat.image_basic_gate` unconditionally forbid `role:` inside workload `image.yaml` `source.credential_ref` (which keeps `provcat` free of `provevi` dependencies). Cloud IAM bindings live exclusively in operator-managed `provcat` `registries:` config so an untrusted `image.yaml` cannot specify another tenant's `role_arn`, `impersonate`, or `tenant` parameter.
2. **Host binding in `check()`, `validate_config()`, post-interpolation `load()`, and `provui`.** `validate_registry_role_binding(host, ref)` checks that `registries.<host>` matches the provider target. It requires exact `<registry-host>` for `azure-acr`, exact `<location>` for `gcp-gar`, and `^\d{12}\.dkr\.ecr(?:-fips)?\.<region>\.amazonaws\.(?:com|com\.cn|eu)\Z` for `aws-ecr`. For `aws-ecr`, it also checks the 12-digit account ID against `account=` when set, or against the `role_arn` account when `account=` is omitted. Reject explicit `username` or `username_ref` alongside `role:`. Run static `validate_registries()` inside `check()` (so `YamlConfig.save()` and `EtcdConfig.save()` enforce registry host binding without running `make_store()` on existing unit-test configs) as well as inside `validate_config()` and `provui._validate_and_save()`. Also invoke `View`-aware `validate_registries_view(loaded_view)` inside `ConfigSource.load()` after `_interpolate()` (covering both flat tenant `View`s and tenant-keyed admin `View`s) so `${oc.env:...}` interpolations cannot bypass host binding.
3. **Resolve-time host verification.** Before writing `DOCKER_CONFIG`, `ImageResolver` verifies that the resolved target host (`source.registry` and `source.ref` host) matches `lease.metadata["registry_host"]` (and `proxyEndpoint` host for ECR) and never sends `role:` credentials to third-party mirror hosts.
4. **Per-tenant isolation.** `view(cfg, None)` keeps each tenant's `registries:` isolated under `catalog.registry_config(host, tenant=org)` so tenants sharing a regional GAR host keep separate impersonation bindings.

## 4. Uncloud `unregistry` over SSH (`source.kind: local_daemon` and `transport: unregistry`)

When `RemoteSshDockerOrchestrator` dispatches a `dev` or opted-in `staging` container run to a remote Linux or cloud VM, developers need fast iteration on locally built images without pushing to a cloud registry. Spec 2 adopts Uncloud's `unregistry` (`docker-pussh`) delta push pattern over SSH.

### 4.1 Architecture and protocol sequence

Upstream `psviderski/unregistry` runs an unauthenticated HTTP OCI Distribution v2 endpoint backed by the remote VM's `containerd` content store. It has no built-in Basic auth, Unix domain socket listeners, or transfer-byte counters. So MahaCata packages a thin, operator-pinned `mahacata-unregistry` helper image that wraps pinned upstream `unregistry` behind an unprivileged in-container reverse proxy. The proxy reads a per-session 256-bit Basic auth token from a `0o600` file and binds to a `0o700` Unix domain socket (or authenticated loopback port). It enforces Basic auth on every OCI v2 request and records exact delta blob bytes written before shutdown. Standard `docker push` over an SSH tunnel then performs native OCI layer deduplication (`HEAD /v2/<repo>/blobs/<digest>`) and transfers only layers missing on the remote VM.

```mermaid
sequenceDiagram
    participant Host as Host (RemoteSshDockerOrchestrator)
    participant LocalD as Local Docker Daemon
    participant SSH as SSH Tunnel (authenticated)
    participant Unreg as Remote mahacata-unregistry helper
    participant RemoteC as Remote containerd / Docker

    Host->>LocalD: inspect local config digest == manifest.image_id
    Host->>SSH: probe remote docker info + verify pinned helper image
    Host->>Unreg: start ephemeral container (--read-only, --tmpfs /tmp, --cap-drop=ALL, 0600 auth file)
    Host->>LocalD: tag local image -> 127.0.0.1:<port>/mahacata-unreg/<id16>:<session>
    LocalD->>SSH: docker push with per-session Basic auth (OCI v2 HEAD dedup + PUT deltas)
    SSH->>Unreg: forward over SSH -L to remote 0700 Unix socket (or authenticated loopback)
    Unreg->>RemoteC: write only missing blobs + manifest into containerd
    Host->>RemoteC: inspect remote config digest + RepoDigest (driver-aware)
    Host->>Unreg: read delta byte count, stop helper, close SSH tunnel, untag local temp tag
    Host->>RemoteC: docker run --pull=never <verified_remote_ref> (air-gapped agent)
    Host->>RemoteC: after exit, untag remote ephemeral tag (preserving cached layers)
```

The sequence diagram above traces the full host-orchestrated lifecycle. Every step runs outside the agent container:

1. **SSH target and local verification.** Validate `ExecutionTarget.ssh_host` against `^[A-Za-z0-9][A-Za-z0-9._-]*\Z` (rejecting leading `-` flag injection) and check `ProfilePolicy.allowed_unregistry_hosts`. Inspect the local Docker daemon (accounting for storage driver semantics in Section 4.4) and verify the local image's OCI config digest matches `manifest.image_id`.
2. **Remote probe and helper bootstrap.** Probe and control SSH invocations use `-o BatchMode=yes -o ClearAllForwardings=yes -o IdentitiesOnly=yes -- <ssh_host>` with every remote argument escaped through `shlex.quote()`. Probe remote `docker info` (Section 4.2) and verify the operator-pinned `mahacata-unregistry` helper image exists on the remote VM (bootstrapping it air-gapped if absent).
3. **Hardened, authenticated ephemeral helper session.** Generate a fresh 256-bit random per-session Basic auth secret on the host. Create a private remote directory with `mktemp -d /tmp/mahacata-unreg-XXXXXX` (`chmod 0700`) and stream the Basic auth secret over SSH stdin into a `0o600` file inside that directory (never through `docker run -e` or CLI argv, which prevents `/proc/<pid>/cmdline` and `docker inspect` exposure). Start `mahacata-unregistry` with `--rm`, `--read-only`, `--tmpfs /tmp:rw,noexec,nosuid,size=64m`, `--cap-drop=ALL`, `--security-opt=no-new-privileges`, `--label com.mahacata.unregistry_session=<session>`, `--label com.mahacata.execution_id=<execution_id>`, and mount the `0o700` session dir and `/run/containerd/containerd.sock`. To open the tunnel safely for `~/.ssh/config` host aliases without inheriting unwanted forwardings, resolve the alias first with `ssh -G -o BatchMode=yes -o ClearAllForwardings=yes -- <ssh_host>`. Extract an explicit allowlist of non-forwarding options (`hostname`, `user`, `port`, `identityfile`, `certificatefile`, `proxyjump`, `userknownhostsfile`, `globalknownhostsfile`) and ignore `LocalForward`, `RemoteForward`, `DynamicForward`, `ProxyCommand`, and `LocalCommand`. Write those allowlisted options to an ephemeral `0o600` temp config (deleted in `finally:`) and run `ssh -F <tmp_cfg> -o BatchMode=yes -o IdentitiesOnly=yes -o ClearAllForwardings=no -o ExitOnForwardFailure=yes -N -L 127.0.0.1:<local_port>:<remote_dir>/unreg.sock -- <resolved_hostname>` (falling back to remote `127.0.0.1:<remote_port>` only if streamlocal forwarding is disabled). Enforce the per-session Basic auth secret in both Unix-socket and TCP modes so other local users on a multi-user control-plane host cannot push images to `127.0.0.1:<local_port>`.
4. **Sanitized delta push.** Tag the local image ephemerally as `127.0.0.1:<local_port>/mahacata-unreg/<image_id_hex[:16]>:<session>` so existing remote tags are never overwritten. Run `docker push` with a host ephemeral `0o700` `DOCKER_CONFIG` carrying only the per-session Basic auth token. Standard OCI Distribution v2 checks `HEAD /v2/.../blobs/<sha256>` against remote `containerd` and uploads only missing layers.
5. **Driver-aware remote check and session teardown.** On classic `overlay2` daemons (when `require_containerd_snapshotter` is `false` in `dev`), bridge the newly pushed image from `containerd` into Docker (Section 4.2). Inspect the materialized image on the remote VM (Section 4.4) and read the helper proxy's `delta_bytes_transferred` counter before stopping it. In `ensure_present()` `finally:`, stop and remove the helper container, remove `<remote_dir>`, close the SSH tunnel, remove the local ephemeral tag, and revoke the ephemeral `DOCKER_CONFIG`. Keep the verified remote runnable ref (`image_resolved_ref` and optional `ephemeral_remote_tag`) intact until the agent container exits.
6. **Agent container start and post-run untag.** `RemoteSshDockerOrchestrator` starts the untrusted agent container with `docker run --pull=never <verified_remote_ref> ...` under the compiled `ProfilePolicy`. After the agent container exits, the orchestrator removes `ephemeral_remote_tag` (when present) without deleting shared layers from `containerd`.

### 4.2 Storage driver caveats and air-gapped bootstrap

Docker storage driver configuration on the remote VM directly affects disk usage and image visibility:

- **`containerd-snapshotter: true` (recommended).** When `/etc/docker/daemon.json` sets `"features": {"containerd-snapshotter": true}`, Docker stores image blobs natively in `containerd`. `mahacata-unregistry` writes delta layers once with zero duplication and instant visibility to `docker image inspect` and `docker run --pull=never`.
- **Classic `overlay2` graph driver (2x bloat and explicit bridge).** Without `containerd-snapshotter`, Docker keeps a separate graph-driver store apart from `containerd`, so blobs written only to `/run/containerd/containerd.sock` are invisible to `docker run`. When `require_containerd_snapshotter` resolves to `true` (default in `strict` mode when `unregistry` is opted in), preflight fails closed with a remediation message explaining how to turn on `containerd-snapshotter`. When `require_containerd_snapshotter` is `false` (`dev`), `UnregistrySshTransport` sets `storage_driver_warning="overlay2_2x_bloat"`, logs an `observed` warning in `provevi`, and imports the pushed image into Docker through `ctr --namespace moby images export - <remote_temp_ref> | docker load` (falling back to explicit `transport_fallback: docker_save_ssh` if `ctr` is unavailable). That extra import causes roughly 2x disk usage on `overlay2` hosts, so operators should periodically prune old dev tags.
- **Air-gapped bootstrap.** Remote VMs without internet access cannot pull the `mahacata-unregistry` helper image. When the operator-pinned helper image is absent on the remote VM and remote pull is disabled or fails, the host records its local helper's OCI config digest (`helper_config_id`). It then streams a tagged export once through `docker save <pinned_helper_ref> | ssh ... docker load` (about 15 to 20 MB). Next it verifies the loaded remote helper with Section 4.4's driver-aware check (`.Id == helper_config_id` on `overlay2`, or manifest digest equal to the operator pin and `config.digest == helper_config_id` through `ctr --namespace moby content get` or `docker save` `manifest.json` on `containerd-snapshotter`) and starts the helper by `helper_config_id` on `overlay2`. If the remote daemon cannot run the helper at all, `UnregistrySshTransport` fails closed instead of falling back without an explicit opt-in. An explicit `dev`-only opt-in (`transport_fallback: docker_save_ssh`) can stream the target image directly when needed.

### 4.3 Strict host-side trust boundary

`unregistry` mounts `/run/containerd/containerd.sock` on the remote VM, which carries host-root privilege equivalent to `/var/run/docker.sock`. Four invariants enforce the boundary from [Spec 1 (code+pkg)](code-and-meta-harness-execution-spec.md) Section 6.2:

1. **Operator-pinned helper image only.** `image.yaml` never specifies the `unregistry` helper image. The `@sha256:` digest of the `unregistry` helper is pinned exclusively in operator-controlled `RemoteSshDockerOrchestrator` configuration or `provcat.yaml` `admin` config, so untrusted manifests cannot execute arbitrary binaries against `containerd.sock`.
2. **Host control plane only.** `UnregistrySshTransport` runs strictly inside `RemoteSshDockerOrchestrator` on the host over operator SSH credentials.
3. **Zero socket or tunnel access in containers.** No agent container ever mounts `/run/containerd/containerd.sock`, `/var/run/docker.sock`, SSH keys, or the `unregistry` socket or port.
4. **Safe orphan cleanup.** The ephemeral `unregistry` container stops and exits before the agent container starts. `RemoteSshDockerOrchestrator.reconcile()` queries `ExecutionStore` for active executions and reaps only `com.mahacata.unregistry_session` containers whose `com.mahacata.execution_id` is terminal or absent (past the reconcile grace period) so it does not disrupt concurrent sibling pushes to the same VM.

### 4.4 Driver-aware digest checks with immutable `code.yaml` and `ProfilePolicy`

- **Never rewrite `code.yaml`.** The ephemeral `127.0.0.1:<local_port>/mahacata-unreg/...` tag exists only during `ensure_present()`. `code.yaml` keeps its logical `image://` URI untouched.
- **Driver-aware config digest vs manifest digest check.** Classic `overlay2` and `containerd-snapshotter` report different hashes in `docker image inspect` `.Id`:
  - On `overlay2`, `ctr --namespace moby images export - | docker load` sets `.Id` to the OCI **config JSON digest** (`manifest.image_id`) and leaves `RepoDigests` empty (`[]`).
  - On `containerd-snapshotter` (`io.containerd.snapshotter.v1`), `.Id` is the **OCI manifest or index digest** rather than the config JSON digest.
  So `UnregistrySshTransport` inspects `DriverStatus` on both daemons and checks digests without contacting any live registry. On `overlay2`, it verifies the pushed manifest digest directly in remote `containerd` (`ctr --namespace moby images ls` and `ctr --namespace moby content get`) before exporting to `docker load`, and then verifies loaded Docker `.Id == manifest.image_id`. On `containerd-snapshotter`, it reads the local manifest JSON from `containerd` (`ctr --namespace moby content get`, or `manifest.json` from `docker save`) to verify `config.digest == manifest.image_id`. It also verifies the manifest digest against `.Id` or the trailing `@sha256:<64-hex>` suffix of `RepoDigests`. Any mismatch aborts before container start and removes the untrusted remote tag.
- **Delta bytes reporting.** Because `docker push` text output is not a stable machine schema, `delta_bytes_transferred` comes directly from the `mahacata-unregistry` authenticated reverse proxy's session byte counter queried before helper shutdown.
- **Enforce `ProfilePolicy.allowed_image_sources` and `allowed_unregistry_hosts`.** In `ProfilePolicy.check_image()`, `source.kind == "local_daemon"` with `source.transport == "local_only"` checks `"local_daemon"`, while `source.transport == "unregistry"` checks `"unregistry"`. Both `"local_daemon"` and `"unregistry"` stay blocked by default in `strict` mode (`prod` and `staging`).

## 5. Catalog-stored `oci_layout` bundles staged through `NodeBlobCache`

Step 6 `provrun-worker` daemons ([Spec 1 (code+pkg)](code-and-meta-harness-execution-spec.md) Section 8.2) run on outbound-only or NAT-isolated VMs with zero inbound SSH and often zero container registry access. Spec 2 lets teams store OCI Image Layout bundles in any `provcat` object store and stage layers lock-free through `NodeBlobCache` (`packages/provcat/src/provcat/node_cache.py`) and `RemoteStagingTransport` (`packages/provrun/src/provrun/staging_transport.py`).

### 5.1 Catalog storage layout and `image.yaml` manifest

An OCI Image Layout v1.1 directory is committed to a `provcat` store (S3, lakeFS, GCS, Azure Blob, or rooted local store) and pinned by `?at=commit:` inside `image.yaml`:

```text
data://acme/platform/prod/oci-bundles/benefits-worker?at=commit:<provcat-sha>
├── oci-layout                 # {"imageLayoutVersion": "1.0.0"}
├── index.json                 # OCI Image Index pointing to manifest or index digest(s)
└── blobs/
    └── sha256/
        ├── <index-hex>        # Optional OCI Image Index JSON (multi-platform bundles)
        ├── <manifest-hex>     # OCI image manifest JSON
        ├── <config-hex>       # OCI image config JSON (equals manifest.image_id)
        └── <layer-hex>...     # Compressed layer tar+gzip or tar+zstd blobs
```

Corresponding `image.yaml` manifest:

```yaml
api_version: provcat.image/v1
kind: worker
name: benefits-worker
description: Air-gapped OCI layout bundle for NAT-isolated worker fleets

digest: sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08
image_id: sha256:4a7f2b9e8c1d0f3a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a
platforms:
  - linux/amd64
user: "1000:1000"
wire_protocol: provrun-worker-v1

source:
  kind: oci_layout
  layout_uri: data://acme/platform/prod/oci-bundles/benefits-worker?at=commit:a1b2c3d4...
  platform: linux/amd64

lineage:
  source_code: code+pkg://acme/benefits/prod/benefits-v1?at=commit:1234abcd...
  base_image: image://acme/platform/prod/ext/docker.io/library/python/3.13-slim?at=commit:5678ef01...

attestation:
  kind: mounted_source
```

Add `provr images register <image-uri> --from-oci-layout <local-dir-or-tar> --layout-uri <data-uri>`. When given a `.tar` archive, extract it into a temp directory using `tarfile.extractall(..., filter="data")` while rejecting symlinks, hardlinks, path traversal (`..`), and total uncompressed bytes above `max_total_image_bytes`. Validate `oci-layout`, `index.json`, and every referenced `blobs/sha256/<hex>` digest locally, and strip untrusted `org.opencontainers.image.ref.name` annotations if desired. Then run image `admit` hooks, upload blobs into the `provcat` store, commit the layout folder with `_admit_internal=True` (so `data://` license or PII gates do not reject or scan already-admitted OCI tar layers), and commit `image.yaml` pinned to that commit.

### 5.2 Control-plane manifest assembly and store presigned URLs

`build_staging_manifest()` in `packages/provrun/src/provrun/staging_transport.py` currently calls `catalog.snapshot(uri)`, which downloads every file in a folder onto the control plane before issuing presigned URLs. Downloading multi-gigabyte OCI layers onto the control plane wastes disk and bandwidth.

Because `provcat-tree-v1` `tree_digest()` (`packages/provcat/src/provcat/cache.py`) hashes sorted `D\0<rel>\0\n` and `F\0<rel>\0<sha256>\n` entries, add a pure helper `tree_digest_from_entries(files, dirs)` in `provcat.cache`. Also extend `StagingEntry` (`packages/provrun/src/provrun/staging_transport.py`) with an optional `oci_verification: OciVerificationMeta | None = None` dataclass round-tripped through `to_dict()`, `redacted_dict()`, and `from_dict()`. Validation on `StagingEntry` requires `oci_verification is not None` and forbids `"index.json"` in `entry.files` when `role == "oci_layout"` (and requires `oci_verification is None` for all other roles). `OciVerificationMeta` carries `expected_root_digest`, `selected_manifest_digest`, `expected_config_digest`, `is_index`, optional `root_index_b64` (capped at 1 MiB for the original multi-platform index JSON when `is_index` is true), and `synthesized_index_b64` (capped at 1 MiB for the clean single-manifest `index.json` bytes with zero `org.opencontainers.image.ref.name` tags).

Add `build_oci_layout_staging_manifest(catalog, image_manifest, *, run_id, target_platform=None, expires_seconds=600, url_issuer=None)` to build a `StagingEntry` (`role="oci_layout"`) by reading only kilobytes of JSON metadata on the control plane:

1. Read `oci-layout` and `index.json` from pinned `source.layout_uri` through `catalog.read()` and verify `imageLayoutVersion == "1.0.0"`.
2. Resolve the root OCI Image Index or manifest matching `image_manifest.digest` across both standard OCI layouts. If `sha256(index.json) == image_manifest.digest`, treat `index.json` itself as the root Image Index (`root_index_bytes = index_bytes`). Otherwise locate the descriptor in `index.json` whose digest equals `image_manifest.digest` and, when its media type is an OCI Image Index or Docker manifest list, read `blobs/sha256/<index_hex>` and verify `sha256(index_blob) == image_manifest.digest`. For any Image Index, select the single child manifest descriptor matching `target_platform` or `source.platform`.
3. Read the selected manifest blob (`blobs/sha256/<manifest_hex>`), verify its SHA-256 equals the descriptor digest, verify every referenced blob path `blobs/sha256/<hex>` matches its descriptor `<hex>`, and verify `config.digest == image_manifest.image_id` when `image_id` is declared.
4. Synthesize clean single-manifest `index.json` bytes referencing only `selected_manifest_digest` with no author-controlled `org.opencontainers.image.ref.name` annotation so `docker load` and `ctr images import` cannot overwrite existing daemon tags or hit dangling descriptors for un-staged platforms. Store `synthesized_index_b64` (and `root_index_b64` when `is_index`) inside `OciVerificationMeta` (requiring no extra Control Plane HTTP route), and issue short-lived presigned read URLs for `oci-layout` and every required `blobs/sha256/<hex>` through `Catalog.issue_presigned_read()` (or `url_issuer` matching `(pinned_file_uri, rel_path, sha256) -> url` for stores without native presigned URLs).
5. Compute `StagingEntry.digest` through `tree_digest_from_entries()` over `{oci-layout, index.json, blobs/, blobs/sha256/, blobs/sha256/<hex>...}` using `sha256(synthesized_index_bytes)` for `index.json`.

Two codebase gaps must be closed alongside this helper:

- **Presigned reads on `GcsStore` and `AzureStore`.** `S3Store` (`packages/provcat/src/provcat/stores/s3.py`) and `LakefsStore` (`packages/provcat/src/provcat/stores/lakefs.py`) already implement `issue_presigned_read()`. Implement `issue_presigned_read()` on `GcsStore` and `AzureStore` with the same strict `?at=version:` or `?at=commit:` requirement that `S3Store` enforces:
  - In `GcsStore` (`packages/provcat/src/provcat/stores/gcs.py`), add `"signing_service_account": str` to `option_types()`, reject `anonymous: true` with `StoreError`, resolve the numeric `generation` from `?at=version:` or the commit manifest, bind `bucket.blob(key, generation=int(gen))`, and sign a V4 URL pinning `generation=<gen>`. Because GCE/GKE Workload Identity and ADC have no local private key, make sure signing credentials include IAM `signBlob` scope. Pass `service_account_email` (from credential metadata or `signing_service_account`) and a refreshed `access_token` to `blob.generate_signed_url(version="v4", expiration=..., service_account_email=..., access_token=...)`. Raise a clear `StoreError` with remediation if keyless user ADC lacks impersonation.
  - In `AzureStore` (`packages/provcat/src/provcat/stores/azure.py`), resolve `version_id` from `?at=version:` or the commit manifest and reject unversioned or ADLS Gen2 hierarchical-namespace (HNS) accounts through `_no_versions()`. For Entra ID credentials, generate a User Delegation SAS with `get_user_delegation_key()` and `generate_blob_sas(..., version_id=version_id)` (requiring account-level `Storage Blob Delegator` and `Storage Blob Data Reader` RBAC). Inspect `client.credential` so both `connection_string_env` and `credential_provider`-injected connection strings fall back to shared account-key SAS. Derive the signed URL base from `blob_client.url` (supporting custom `account_url` and Azurite `BlobEndpoint`), and explicitly append `versionid={quote(version_id)}` alongside the SAS query string because `generate_blob_sas()` does not inject `versionid` automatically.
- **`RemoteStagingTransport` role, byte caps, index materialization, and mount exclusion.** Extend `STAGING_ROLES` in `packages/provrun/src/provrun/staging_transport.py` to `("input", "skill", "context_pack", "oci_layout")`. Add `max_blob_bytes_by_role` (keeping `512 MiB` default for `input`, `skill`, and `context_pack`, and defaulting to `4 GiB` for `oci_layout`) plus `max_total_image_bytes` (default `16 GiB`) to block decompression or disk exhaustion bombs. Pass per-role `max_bytes` into `fetch_blob(ref, *, max_bytes=...)` and `_stream_fetch_to_file(..., max_bytes=...)`, cap custom `fetcher` responses to `max_bytes`, and enforce `max_total_image_bytes` across `oci_layout` entries inside `materialize_entry()` and `materialize_manifest()`. In `materialize_entry()`, when `entry.role == "oci_layout"`, decode `entry.oci_verification.synthesized_index_b64` (checking `<= 1 MiB` and counting it toward `max_total_image_bytes`), install it through `self.cache.put_blob_bytes()`, and pass `("index.json", synth_sha256)` alongside `entry.files` into `self.cache.materialize_from_blobs()`. Explicitly skip `role == "oci_layout"` in `LocalBindStager` and agent sandbox mount builders so image layers are never bind-mounted into agent containers.

### 5.3 `NodeBlobCache` transport and container runtime load

Execution splits by `ExecutionTarget.kind`:

- **Remote targets (`remote_ssh` and `remote_worker`).** The host control plane runs `build_oci_layout_staging_manifest()` and ships the `StagingEntry` (`role="oci_layout"`, with `OciVerificationMeta` and presigned URLs) inside the execution staging manifest. `OciLayoutCacheTransport` executes on the remote VM inside the host-side SSH runner (`RemoteSshDockerOrchestrator`) or Step 6 `provrun-worker` daemon, loading into the remote VM's container daemon with zero store or registry credentials.
- **Local target (`local_docker`).** When `staging_transport` is `None` or the backing store has no native `issue_presigned_read()` (such as `LocalStore`, since `RemoteStagingTransport` rejects `file://` URLs), `OciLayoutCacheTransport` runs on the local host. It stages `catalog.snapshot(source.layout_uri)` into local `NodeBlobCache` (`NodeBlobCache.snapshot()`), checks the exact same OCI hash chain, and loads the image into the local Docker daemon.

On an outbound-only remote VM (or local host using presigned URLs), `OciLayoutCacheTransport` stages and loads the image in five steps:

1. **Lock-free blob cache hits.** For every `StagingFileRef` in the `oci_layout` entry, `RemoteStagingTransport.fetch_blob()` checks `NodeBlobCache.get_blob(sha256)`. Because OCI layer blobs are content-addressed by SHA-256, shared base layers across different `image://` entries hit `<root>/blobs/sha256/<ab>/<cd>/<sha256>` (mode `0o444`) with zero network calls and zero `fcntl.flock` contention across concurrent workers.
2. **Verified streaming download on miss.** Missing blobs download over validated HTTPS (no ambient proxy, no HTTPS-to-HTTP redirect downgrade) into `.provcat-node/tmp`. The transport verifies exact byte size and SHA-256 before an atomic `os.replace()` into `blobs/sha256/`. Decode `oci_verification.synthesized_index_b64` (checking byte size <= 1 MiB) and install its verified bytes into `NodeBlobCache` through `put_blob_bytes()`.
3. **CoW layout materialization.** `NodeBlobCache.materialize_from_blobs()` assembles `oci-layout`, synthesized `index.json`, and `blobs/sha256/*` under `<root>/trees/folder/<tree_digest>/<name>` using copy-on-write clones. It confirms `tree_digest(snap_path) == entry.digest` and rejects symlinks or shared hardlink inodes through `assert_distinct_inodes()`.
4. **Full OCI hash-chain check.** Before invoking the container runtime, `OciLayoutCacheTransport` verifies `oci-layout` (`1.0.0`) and parses synthesized `index.json`. If `oci_verification.is_index` is true, it decodes `root_index_b64`, verifies `sha256(root_index_bytes) == image.yaml.digest`, and confirms `selected_manifest_digest` appears inside that index. For both single-manifest and index bundles, it verifies `sha256(selected_manifest_blob) == selected_manifest_digest`, verifies `config.digest == image.yaml.image_id` (when declared), and checks every referenced layer blob inside `blobs/sha256/` for exact SHA-256 and byte size.
5. **Driver-aware runtime import and start.** Check whether the local daemon already holds the image by driver-aware lookup (`selected_manifest_digest` on `containerd-snapshotter` or `expected_config_digest` on `overlay2`) and verify that the config digest matches `image.yaml.image_id`. If the image is present, skip import. Otherwise:
   - On `containerd-snapshotter` or native `containerd`, stream an uncompressed OCI layout tar built from the verified read-only tree into `docker load` (Docker 25+ with containerd snapshotter) or `ctr images import --base-name mahacata-oci/<config_hex[:16]>`.
   - On classic `overlay2` daemons without `ctr`, stream a deterministic Docker-save format tar (`manifest.json` with sanitized repo tag `mahacata-oci/<config_hex[:16]>:<manifest_hex[:12]>`, `<config_hex>.json`, and `<layer_hex>/layer.tar`) built on the fly from the verified read-only `NodeBlobCache` blobs into `docker load` without mutating the cache.
   After import, verify the loaded daemon config digest matches `image.yaml.image_id` and return the verified daemon-runnable ref (`selected_manifest_digest` on `containerd-snapshotter`, `image_id` on `overlay2`). Start the untrusted agent container with `docker run --pull=never <verified_ref> ...` and zero access to `NodeBlobCache` or presigned URLs.

## 6. Scanner hooks with stage promotion and `data://` admission

Spec 1 introduces the `"admit"` spot in `packages/provcat/src/provcat/hooks.py` and attaches `provcat.image_basic_gate`, `provrun.image_registry_gate`, and `provrun.image_attestation_gate` to `write_image()`. Spec 2 completes the admission system across vulnerability scanners, SBOM generation, stage promotion, and `data://` ingestion.

### 6.1 External vulnerability scanner and SBOM hooks

Scanner hooks implement the standard `provcat.hooks` middleware signature (`def hook(ctx, req, next)`) and register under `[project.entry-points."provcat.hooks"]` in `provrun` (or external plugin packages). Registering there keeps `provcat` free of `provrun` or scanner CLI dependencies. Because image, stage, and data gates share the single `"admit"` spot, every `"admit"` hook must inspect `req.args.get("kind")` (`"image"`, `"stage_promote"`, or `"data"`) and return `next(req)` immediately for non-matching kinds.

Add an optional `reader: CatalogReaderView | None = field(default=None, repr=False, compare=False)` attribute on `Context` so admission hooks can read manifests, schemas, and VEX files without putting a live `Catalog` in `req.args` (which `provcat.hooks.log()` stringifies). `Context.reader` stays excluded from `log()` output and exposes read-only `stat`, `read`, `list`, `log`, and `read_image`. Update `LocalStore.log()` (`packages/provcat/src/provcat/stores/local.py`) to honor `?at=commit:<id>` identically to `ObjectStore.log()` (raising `NotFound` if absent) so `ctx.reader.log(pinned_uri, limit=1)` returns exact commit metadata on `LocalStore`, `ObjectStore`, and `LakefsStore`.

For SBOM storage, `provrun.image_sbom_gate` appends a lightweight `PendingArtifact(folder_uri, filename, content, sha256)` handle (whose `__str__()` renders only `PendingArtifact(uri=..., sha256=..., size=...)` without raw bytes, also summarized by `hooks.log()`) to `req.args["pending_artifacts"]`. Each SBOM lives inside its own per-pin folder `data://<org>/<domain>/<env>/sboms/<name>/<pin_hex>` as `sbom.spdx.json` (for SPDX) or `sbom.cdx.json` (for CycloneDX) because `ObjectStore.commit()` and `LocalStore.commit()` commit folders only. Then `write_image()` checks whether an identical SBOM commit already exists on `folder_uri.rstrip("/")` and reuses it to keep re-admission idempotent when `allow_empty=False`. Otherwise it commits the new SBOM bytes on that folder URI with `_admit_internal=True`, stamps `manifest["attestation"]["sbom_uri"] = f"{folder_uri.rstrip('/')}/{filename}?at=commit:{commit_id}"`, and persists updated `req.args["manifest"]` fields alongside `manifest.admission.checks`.

| Entry point | External tool | Supported `source.kind` | Behavior on pass / fail |
|---|---|---|---|
| `provrun.image_trivy_gate` | `trivy` | `registry`, `local_daemon`, `oci_layout` | Scans pinned `<canonical_ref>@sha256:<digest>`, local `image_id`, or `oci_layout` directory; fails closed with `AccessDenied` when CVE counts exceed policy thresholds; appends scanner version, DB timestamp, and severity counts to `req.args["checks"]`. |
| `provrun.image_grype_gate` | `grype` | `registry`, `local_daemon`, `oci_layout` | Same normalized verdict and `AccessDenied` contract using Anchore Grype (`oci-dir:<path>` for `oci_layout`). |
| `provrun.image_sbom_gate` | `syft` or `trivy` | `registry`, `local_daemon`, `oci_layout` | Generates SPDX or CycloneDX JSON SBOM, queues `PendingArtifact` for folder `data://<org>/<domain>/<env>/sboms/<name>/<pin_hex>` (`sbom.spdx.json` or `sbom.cdx.json`, where `<pin_hex>` uses `digest or image_id` stripped of `sha256:`), sets `manifest["attestation"]["sbom_uri"]`, and appends its verdict. |

Execution and anti-forgery guardrails shared by all scanner hooks:

1. **Immutable targets and no shell interpolation.** Always scan immutable `<canonical_ref>@sha256:<digest>`, verified `oci-dir:<path>`, or local `image_id` (never mutable tags). Invoke scanners with explicit argv arrays (`shell=False`) and pass registry credentials strictly through a per-host `0o700` ephemeral `DOCKER_CONFIG` directory deleted in `finally:`.
2. **Fail closed on tooling errors.** A missing scanner binary, non-zero execution failure, timeout (default 180 seconds), or malformed JSON output raises `AccessDenied` rather than passing without error.
3. **Pinned VEX and policy thresholds.** Configure `max_critical` (default `0`), `max_high` (default `0` in `prod`, configurable in `dev`/`staging`), `ignore_unfixed` (boolean), and optional VEX/ignore files only through `?at=commit:` pinned `data://` URIs verified by SHA-256. Record every effective threshold and VEX commit pin in verdict `details`.
4. **Commit-metadata verdict binding and reserved key.** In addition to writing `manifest.admission.checks` inside `image.yaml`, `write_image()` passes verified verdicts through an internal-only parameter (`_admission_verdicts`) into `Catalog.commit()` to populate immutable store commit metadata (`metadata["provcat.admission"]`, bound to `image_yaml_sha256`). Both `Catalog.commit()` and `Catalog.merge()` reserve `"provcat.admission"` and reject any caller-supplied `"provcat.admission"` key in `metadata` (for both logical and physical URIs), so hand-edited `image.yaml` commits or branch merges outside `write_image()` cannot forge passing admission verdicts.

### 6.2 Stage promotion and deletion `admit` hooks (`provc` and `provui`)

Today, `provc config set stage`, `provc config delete stage` (`packages/provcat/src/provcat/cli.py`), and `POST` / `DELETE /api/v1/catalog/elements` with `kind="stage"` (`packages/provui/src/provui/catalog_api.py`) mutate `stages:` directly on `ConfigSource` without opening a `Catalog` or invoking `provcat.hooks`.

Following MahaCata's core-first invariant ([Execution runtime architecture spec](execution-runtime-architecture-spec.md) Section 3), Spec 2 routes both CLI and web stage writes and deletes through core `Catalog` methods:

```python
Catalog.set_stage(
    uri: str | Uri,
    stage_updates: Mapping[str, str],   # {stage_name: target_selector}
    *,
    replace_all: bool = False,          # True when replacing the whole stages[uri] map
    tenant: str | None = None,
    admin: bool = False,
    rescan: bool = False,
    allow_protected: bool = False,      # Explicit approval to remove/replace protected image stages
) -> dict[str, Any]

Catalog.delete_stage(
    uri: str | Uri,
    stage: str | None = None,           # None deletes all stages under uri
    *,
    tenant: str | None = None,
    admin: bool = False,
    allow_protected: bool = False,      # Explicit approval to delete protected image stages
) -> dict[str, Any]
```

Supporting plumbing required in `packages/provcat`:

1. **Uniform `writable` contract on `ConfigSource` and `Catalog.open()`.** Add a `writable: bool` attribute across `ConfigSource`, `YamlConfig`, `EtcdConfig`, and `EmptyConfig`. Keep `EtcdConfig(url, timeout=5.0, writable: bool = True)` and let `open_config(spec, writable=None)` default `writable` to `False` for YAML/Empty sources and `True` for `etcd://`. Honor an explicit `writable=False` on `etcd://`, and remove the `or isinstance(source, EtcdConfig)` bypass in `provui`'s `_is_writable_source()` and `/health`. Add `writable: bool = False` to `Catalog.open()`, forwarding explicit `writable=writable` to `open_config()` (so `Catalog.open("etcd://...", writable=False)` stays read-only for `set_stage`/`delete_stage`) and failing closed with `ConfigError` whenever a caller passes `writable=True` with an already-constructed read-only `ConfigSource`. Attach `request.app.state.catalog_source` onto the `Catalog` opened in `provui._open_catalog()` (`packages/provui/src/provui/catalog_api.py`).
2. **Three-way config scope.** `Catalog.set_stage()` and `Catalog.delete_stage()` explicitly support all three config scopes (`shared`, `tenant:<name>`, and `admin`) that `provc config set` supports, and enforce tenant URI ownership (`parse(uri).authority == tenant`) whenever `tenant` is set. In `provui`, map `_target_bucket()`'s `tenant="admin"` convention directly to `admin=True, tenant=None`.
3. **Atomic prefix CAS in `EtcdConfig`.** Update `EtcdConfig.raw()` (`packages/provcat/src/provcat/config.py`) to read the entire `<prefix>/` subtree in one atomic `/v3/kv/range` (`range_end`) request, recording per-key `mod_revision` values (`0` for absent keys) and the tenant list on the active `locked()` context without adding extra metadata keys under `<prefix>/`. Inside `locked()`, `EtcdConfig.save()` derives deleted-tenant keys from that snapshot (avoiding a separate `self._tenant_names()` read outside the atomic snapshot) and runs an etcd v3 `/v3/kv/txn` `compare` clause against those per-key `mod_revision` values so concurrent `Catalog.set_stage()` updates fail with a retryable `ConfigConflictError(ConfigError)`. Keep direct `EtcdConfig.save()` outside `locked()` working for existing `test_etcd_config.py` callers, and upgrade both `FakeEtcd` (`packages/provcat/tests/conftest.py`) and `_fake_call` (`packages/provcat/tests/unit/test_provcat_cli_parity.py`) to support `range_end`, `mod_revision`, and `txn` `compare`.

Execution flow inside `Catalog.set_stage()` and `Catalog.delete_stage()`:

1. Acquire `config_source.locked()`, read `raw()`, and inspect existing `stages[uri]` entries for the target scope.
2. Prepend built-in `provcat.stage_target_gate` at the front of the `"admit"` chain whenever it is not already present (checking with `provcat.hooks.same()` so pre-configured `hooks.yaml` entries never raise `ConfigError("hooks: a hook would run twice at admit")`), even when `PROVCAT_HOOKS` and `~/.config/provcat/hooks.yaml` are unset.
3. Compute the full diff of `(stage, action, previous_target, new_target)` pairs, including `action="delete"` when `delete_stage()` runs or when `replace_all=True` would drop an existing stage (so protected `image://` stages are not deleted without running `admit` hooks).
4. For each affected stage, invoke `self.hooks.run()` at spot `"admit"` with `Request(spot="admit", logical=parse(uri), physical=None, args={"kind": "stage_promote", "action": action, "stage": stage, "target": new_target, "previous_target": prev, "scope": scope, "rescan": rescan, "allow_protected": allow_protected, "checks": checks})`.
5. Only after every hook calls `next(req)` without raising `AccessDenied`, update `stages:`, run `validate_config()`, and call `source.save(updated)`. Any denial aborts the entire multi-stage update atomically without writing to the config.

Two built-in hooks enforce stage promotion policy:

- **`provcat.stage_target_gate`** (in `provcat`, always active on `Catalog.set_stage()` and `Catalog.delete_stage()`). It enforces Spec 1's rule that `image://` stage targets must be `commit:<sha>`. For `image://` URIs, it also checks through `ctx.reader` that the commit exists in the store and blocks deleting protected stages (`active`, `canary`, `production`, `prod`) unless `allow_protected=True`. Default-on checks apply only to `image://` so existing `data://` stage tests remain unaffected unless an operator attaches a data-stage policy hook.
- **`provrun.image_stage_promotion_gate`** (in `provrun`). When promoting an `image://` URI to a protected stage (`active`, `canary`, `production`), it loads the target `image.yaml` commit and its commit metadata through `ctx.reader` and checks four conditions. First, required admission checks (`provcat.image_basic_gate`, configured scanner hook, and `cosign`/`slsa` attestation when required) must appear as `passed` in both `manifest.admission.checks` and immutable commit metadata `provcat.admission` matching `image_yaml_sha256`. Second, `source.kind` must be permitted for the target environment (blocking `local_daemon` and `unregistry` promotion onto `prod` stages). Third, the latest vulnerability scan timestamp must be within `max_image_scan_age_hours` (default 168 hours, using the stricter of the gate's setting and `ProfilePolicy.execution.max_image_scan_age_hours` when a profile is active). When `rescan=True` is passed through `provc config set stage --rescan` or `provr images promote --rescan`, the gate runs the configured scanner hook first and refuses promotion if new violations appear. Fourth, `rollback` stages may point to an earlier admitted commit only if `max_critical == 0` still holds (unless an explicit break-glass policy flag is set).

Surface integration:

- **`provc config set stage` and `provc config delete stage`** add optional `--rescan` (on `set`) and `--allow-protected` (on `set` and `delete`), open `Catalog.open(..., writable=True)` over the target `ConfigSource` (preserving `--tenant`, `--admin`, and process hooks from `PROVCAT_HOOKS` or `~/.config/provcat/hooks.yaml`), and call `cat.set_stage(...)` or `cat.delete_stage(...)`. On `AccessDenied`, they print the hook denial reason to stderr and exit with code 1. `provc config push` adds `--force` for non-stage sections, runs `validate_config()`, and evaluates `"admit"` hooks (including always-on `provcat.stage_target_gate` and any loaded `hooks.yaml` gates) on every new or modified `stages:` entry, even on a fresh etcd cluster, using a read-before-save CAS check.
- **`provui` `POST` and `DELETE /api/v1/catalog/elements` (`kind="stage"`)** preserve existing required `&stage=` `400` validation and `dry_run` preview on `DELETE`, accept optional `allow_protected: bool = False`, and enforce `_assert_safe_store()` when a URI resolves through a scheme so `ctx.reader` never probes unrooted host `file://` paths. After existing RBAC (`@require("catalog.write")` / `@require("catalog.delete")`) and CSRF checks, they call `cat.set_stage(...)` and `cat.delete_stage(...)` inside `request.app.state.config_lock`. They map `provcat.hooks.AccessDenied` to HTTP `403 Forbidden` with the denial reason and include `admission_checks` in the `200 OK` JSON response alongside `grant_id`.

### 6.3 Admission hooks for `data://` ingestion

Datasets ingested under `data://` and `data+table://` reuse the exact same `provcat.hooks` `"admit"` spot with `args["kind"] == "data"`.

- **When data admission runs.** Add `Catalog.admit_data(uri, *, schema_uri=None, license_id=None, metadata=None)` and extend `Catalog.commit(uri, message, metadata=None, *, schema_uri=None, license_id=None, _admit_internal=False)` so logical `data://` and `data+table://` commits run `"admit"` automatically whenever at least one hook is registered at `"admit"` and `_admit_internal` is `False` (keeping `_admit_internal` private so callers have no public `admit` bypass). Running at `commit()` (and explicit `admit_data()`) rather than only per-file `put()` validates multi-file datasets (such as partitioned Parquet tables or sharded CSV folders) atomically before minting an immutable commit ID. Non-commit stores (`supports_commits=False`) require explicit `Catalog.admit_data()` and are already blocked in `strict` mode because `strict` requires pinned commits.
- **File enumeration and request contract.** Add an optional `pending_files(uri)` store helper (`ObjectStore` / `LocalStore` staged file list and `LakefsStore` uncommitted branch diff API, scoped to `uri`'s path and filtering out removed entries where `type == "removed"` so hooks do not crash reading deleted files). `Catalog.commit()` passes that file list into `Request(spot="admit", logical=logical_uri, physical=physical_uri, args={"kind": "data", "files": file_entries, "schema_uri": schema_uri, "license_id": license_id, "commit_message": message, "metadata": meta, "checks": checks_list})`. When all hooks pass, `Catalog.commit()` stores a compact JSON summary of `checks_list` under commit metadata key `"provcat.admission"` so downstream runs and `provevi` can audit dataset admission.

Reference `data://` hook adapters cover schema, license, and PII checks:

1. **`provcat.data_schema_gate`** (built into `provcat`, zero ML deps). It validates JSON, JSONL, and CSV files natively against a pinned `?at=commit:` JSON Schema or column schema descriptor. Parquet footer validation is gated behind an optional `provcat[parquet]` extra and fails closed with a clear error when Parquet schema validation is requested without that extra installed.
2. **`provcat.data_license_gate`** (built into `provcat`, zero ML deps). It requires declared `license` and `source` metadata on datasets committed to `staging` or `prod`, and checks `license` against an allowed SPDX identifier list (for example `MIT`, `Apache-2.0`, `CC-BY-4.0`).
3. **External PII gate plugins** (for example `provcat_pii.presidio_gate` or regex-based `provrun.data_pii_gate` registered through `provcat.hooks`). These hooks scan staged text, CSV, JSON, or Parquet samples for disallowed PII entities (SSN, payment cards, emails, phone numbers, credentials). They warn in `dev` and raise `AccessDenied` in `staging` and `prod`, which keeps heavy NLP libraries outside `provcat` core.

## 7. `ProfilePolicy` and `provevi` evidence extensions

Spec 2 extends `ProfilePolicy` (`packages/provevi/src/provevi/profiles.py`) and `provevi` run evidence strictly additively on top of Spec 1 Sections 8.3 and 8.4.

### 7.1 `ProfilePolicy` (`execution:`) extensions

Following Spec 1 Section 8.3, `compile_profile_policy(source, *, profile_pin=None)` stores omitted image-policy fields as `None` on `ProfilePolicy` and resolves mode-dependent defaults inside `check_image(..., mode=...)`. Storing `None` keeps omitted fields in `strict` profiles distinguishable from explicit permissive overrides.

| `execution:` field | Status | Effective default when omitted (`lenient` / `dev`) | Effective default when omitted (`strict` / `staging`, `prod`) | Behavior |
|---|---|---|---|---|
| `allowed_image_sources` | Extended from Spec 1 | `["registry", "local_daemon", "unregistry", "oci_layout"]` | `["registry", "oci_layout"]` | Permits registry and air-gapped `oci_layout` bundles in `strict` mode while keeping `"local_daemon"` and `"unregistry"` blocked unless explicitly opted in. |
| `allowed_unregistry_hosts` | New | `[]` (opt-in; `dev` profiles list hosts or `["*"]`) | `[]` (default deny; no SSH host allowed unless listed) | Uniform default-deny opt-in allowlist (matching `allowed_cross_env_mcps`) checked by `UnregistrySshTransport` before opening an SSH tunnel. |
| `require_containerd_snapshotter` | New | `false` | `true` | Fails closed on remote `overlay2` daemons when `unregistry` is opted in under `strict` profiles. |
| `max_image_scan_age_hours` | New | `null` (unchecked) | `null` (opt-in, e.g. `168`) | Rejects stale scanner verdicts during stage promotion and strict pre-start checks. |

Update `resolve_profile()`, `_deep_merge_section()`, and `_check_control_loosening()` in `packages/provevi/src/provevi/profiles.py` so child profiles under `override_policy: strict` compare omitted parent keys against their strict defaults (`allowed_image_sources=("registry", "oci_layout")`, `allowed_unregistry_hosts=()`, `require_containerd_snapshotter=True`), whether the parent omits `execution:` wholly or omits individual keys inside `execution:`. Add `allowed_unregistry_hosts` to `optin_list_paths` and `("execution", "max_image_scan_age_hours")` to `cap_paths` so child profiles cannot widen SSH targets or raise or clear a parent's scan-age ceiling.

### 7.2 `provevi` evidence additions

No new `provevi` event type is needed. `ResolvedImageContext` (passed through `RunSpec` into `InProcessBackend._supervise()`) carries four optional Spec 2 fields recorded onto `sandbox_started` alongside Spec 1's `image_resolved_ref`, `image_id`, `attestation_verified`, and `registry_lease_id`:

- `image_transport`: `"registry"`, `"local_only"`, `"unregistry"`, or `"oci_layout"`.
- `image_role_provider`: optional `"azure-acr"`, `"gcp-gar"`, or `"aws-ecr"` (never contains tokens or tenant secrets).
- `oci_layout_tree_digest`: optional SHA-256 `tree_digest` of the materialized `oci_layout` directory in `NodeBlobCache`.
- `transport_stats`: non-secret mapping `{cache_hit_blobs, downloaded_blobs, delta_bytes_transferred, storage_driver_warning}`.

Every presigned URL recorded in diagnostic metadata passes through `redact_presigned_url()`, and every cloud lease passes through `SecretLease.redacted_dict()`.

## 8. Scope

### In scope (Spec 2)

- Pure-stdlib `parse_role_ref()` and `validate_registry_role_binding()` in `provcat`, plus `AzureAcrRoleSecretsManager`, `GcpGarRoleSecretsManager`, and `AwsEcrRoleSecretsManager` in `provrun.secrets`, `default_secrets_manager()` registration, `provrun[azure]` and `provrun[gcp]` extras, thread-safe `revoke()` cleanup, `ModelEndpoint` and `_NEVER_FORWARD_ENV_KEYS` isolation, and post-interpolation `registries:` host-binding validation in `provcat.config` and `provui`.
- `ImageDistributionTransport(ABC)`, `ExecutionTarget`, `ImageMaterializationContext`, and `MaterializedImage` integrated into `ImageResolver` and `ResolvedImageContext`.
- `UnregistrySshTransport` for `RemoteSshDockerOrchestrator`, including operator-pinned `unregistry` helper image, mandatory per-session Basic auth delivered through a `0o600` file, hardened SSH flags and `shlex.quote()`, `containerd-snapshotter` detection, `overlay2` warning, air-gapped `docker save | ssh docker load` bootstrap, driver-aware config/manifest digest verification, and execution-aware orphan container cleanup.
- `source.kind: oci_layout` in `provcat.images`, `tree_digest_from_entries()` in `provcat.cache`, `issue_presigned_read()` on `GcsStore` and `AzureStore`, `build_oci_layout_staging_manifest()`, `"oci_layout"` role and byte/total caps in `RemoteStagingTransport`, and `OciLayoutCacheTransport` over `NodeBlobCache` for Step 6 `provrun-worker` daemons.
- External scanner and SBOM admission hooks (`provrun.image_trivy_gate`, `provrun.image_grype_gate`, `provrun.image_sbom_gate`), `Context.reader` read-only catalog capability, commit-metadata verdict binding (`provcat.admission`), unified `Catalog.set_stage()` with `EtcdConfig` CAS locking wiring `admit` hooks onto `provc config set stage` and `provui` `POST /api/v1/catalog/elements` (`kind="stage"`), and `data://` `admit` hook contract (`Catalog.admit_data()` and `Catalog.commit()`).
- `ProfilePolicy` extensions (`allowed_image_sources`, `allowed_unregistry_hosts`, `require_containerd_snapshotter`, `max_image_scan_age_hours`), `_check_control_loosening()` updates, and `provevi` `sandbox_started` evidence fields.

### Out of scope (deferred to later specs)

- Kubernetes or Argo native `imagePullSecrets` and cluster-side admission webhook controllers (`RemoteOrchestrator`).
- Peer-to-peer cluster layer distribution daemons (such as Dragonfly or Spegel) and lazy eStargz/Nydus remote snapshotters.
- Scheduled background CVE re-scanning daemons. Spec 2 gives synchronous hooks on admission and stage promotion, while scheduled cron re-scans are a separate operations job.

## 9. Phased implementation plan and acceptance criteria

Spec 2 lands in four incremental PRs after Spec 1 (PRs A to D of [Spec 1](image-catalog-spec.md)) merges:

1. **PR 2A (Cloud `role:` token exchange in `provrun.secrets` and `provcat.config`).**
   - Add `parse_role_ref()`, `validate_registry_role_binding()`, and `validate_registries()` in `provcat` (re-exported in `provrun.secrets`), running static registry host-binding validation inside `check()`, `validate_config()`, and `provui._validate_and_save()`, plus post-interpolation `validate_registries_view()` inside `ConfigSource.load()`.
   - Add `AzureAcrRoleSecretsManager`, `GcpGarRoleSecretsManager`, and `AwsEcrRoleSecretsManager` with lazy SDK imports (`provrun[azure]`, `provrun[gcp]`) and injectable test factories, register them in `default_secrets_manager()`, and implement thread-safe `shutil.rmtree` `revoke()` cleanup on base `SecretsManager`.
   - Forbid `role:` unconditionally in workload `image.yaml` `source.credential_ref`, reject cloud registry `role:` refs case-insensitively in `ModelEndpoint`, `McpAuthConfig`, `Broker.authorize_model()`, `Broker.authorize_mcp()`, and `mcp_gateway.py`, reject non-`None` `target_env` on cloud `role:` managers, and add `DOCKER_AUTH_*`, `DOCKER_BEARER_TOKEN`, and `DOCKER_CONFIG` to `_NEVER_FORWARD_ENV_KEYS`.
   - Add unit tests verifying ACR `/oauth2/exchange` and `/oauth2/token` (including tenant claim checks and redirect blocking), GAR `cloud-platform.read-only` scope and domain-scoped SA impersonation, ECR `get_authorization_token()` with `account` + `role_arn` and `proxyEndpoint` validation, TTL clamping, error sanitization, and redaction invariants.
2. **PR 2B (`ImageDistributionTransport` interface and `unregistry` over SSH).**
   - Extract `ExecutionTarget`, `ImageMaterializationContext`, `MaterializedImage`, and `ImageDistributionTransport(ABC)`. Adapt Spec 1's `RegistryPullTransport` and `LocalDaemonTransport` and fold `MaterializedImage` into `ResolvedImageContext`.
   - Ship the thin `mahacata-unregistry` authenticated reverse-proxy helper image and implement `UnregistrySshTransport` for `RemoteSshDockerOrchestrator` with an operator-pinned digest, mandatory per-session Basic auth through a `0o600` file, strict SSH validation, and `shlex.quote()`. Include the `containerd-snapshotter` probe with `overlay2` `ctr images export | docker load` bridge, air-gapped bootstrap, driver-aware config and manifest digest checks, post-run ephemeral tag cleanup, and execution-aware orphan container cleanup in `reconcile()`.
   - Extend `ProfilePolicy` (`allowed_image_sources`, `allowed_unregistry_hosts`, `require_containerd_snapshotter`, `max_image_scan_age_hours`), `resolve_profile()`, `_deep_merge_section()`, and `_check_control_loosening()`, plus `provevi` `sandbox_started` transport fields.
3. **PR 2C (`oci_layout` bundles through `NodeBlobCache` and presigned GCS/Azure reads).**
   - Add `source.kind: oci_layout`, `layout_uri`, and `platform` validation in `provcat.images`, `tree_digest_from_entries()` in `provcat.cache`, and safe `filter="data"` tar ingestion in `provr images register --from-oci-layout`.
   - Implement pinned `issue_presigned_read()` on `GcsStore` (`signing_service_account` option, `anonymous` guard, `generation` pinning, IAM `signBlob`) and `AzureStore` (`versionid` query param, User Delegation SAS, `client.credential` shared-key fallback, HNS guard).
   - Extend `StagingEntry` (`OciVerificationMeta`), `STAGING_ROLES`, per-role `max_blob_bytes_by_role`, and `max_total_image_bytes` in `RemoteStagingTransport` (excluding `oci_layout` from agent bind mounts), add `build_oci_layout_staging_manifest()`, and implement `OciLayoutCacheTransport` (`NodeBlobCache` blob reuse, full OCI index/manifest/config/layer hash-chain verification, and driver-aware `docker load` / `ctr images import`).
   - Add end-to-end tests proving a credential-free worker daemon stages a multi-layer `oci_layout` bundle through `NodeBlobCache`, reuses shared base layers with zero extra downloads on a second image, rejects tampered blobs, and runs with `--pull=never`.
4. **PR 2D (Scanner hooks, stage promotion gates, and `data://` admission).**
   - Add read-only `Context.reader` (`repr=False, compare=False`) and `PendingArtifact` in `provcat.hooks`, honor `?at=commit:` in `LocalStore.log()`, and reserve `"provcat.admission"` in both `Catalog.commit()` and `Catalog.merge()`. Wire commit-metadata verdict binding and idempotent per-pin folder SBOM commits in `write_image()`, and add `provrun.image_trivy_gate`, `provrun.image_grype_gate`, `provrun.image_sbom_gate`, and `provrun.image_stage_promotion_gate` (all implementing `req.args.get("kind")` passthrough).
   - Add uniform `writable` on `ConfigSource` and `Catalog.open()`, atomic prefix CAS locking on `EtcdConfig`, and `Catalog.set_stage()` / `Catalog.delete_stage()` (with `allow_protected=False`) running deduplicated `provcat.stage_target_gate` plus configured `"admit"` hooks. Wire `provc config set/delete stage` (`--rescan`, `--allow-protected`), `provc config push` (`--force`), and `provui` `POST`/`DELETE /api/v1/catalog/elements` (`kind="stage"`) through them.
   - Add `pending_files()` (scoped and omitting deletions on `LakefsStore`), `Catalog.admit_data()`, `Catalog.commit()` `"admit"` integration for `data://` and `data+table://`, optional `provcat[parquet]` extra in `packages/provcat/pyproject.toml`, and built-in `provcat.data_schema_gate` and `provcat.data_license_gate` (plus PII gate plugin tests).
   - Update `docs/images.md`, `docs/reference.md`, and `docs/api/index.md` with real output and pass `smalldocs render docs --strict` and `smalldocs check docs`.

### Acceptance criteria for Spec 2 completion

- `role:azure-acr/...`, `role:gcp-gar/...`, and `role:aws-ecr/...` resolve through `default_secrets_manager()`, clamp lease TTL to provider expiry minus 60 seconds, and enforce host binding in `validate_config()`, `ConfigSource.load()`, `provui`, and `ImageResolver`. They expose zero secret material in `repr()`, `redacted_dict()`, or `SecretError` messages, and remove ephemeral `DOCKER_CONFIG` directories thread-safely on `revoke()`.
- `worker_secrets_manager()`, `ModelEndpoint`, `McpAuthConfig`, `Broker.authorize_model()`, `Broker.authorize_mcp()`, `mcp_gateway.py`, and `build_worker_env()` refuse cloud registry `role:` references and never forward `DOCKER_AUTH_*`, `DOCKER_BEARER_TOKEN`, or `DOCKER_CONFIG` to workers or MCP servers.
- `UnregistrySshTransport` uses only an operator-pinned `unregistry` helper with mandatory per-session Basic auth over hardened SSH flags without rewriting `code.yaml`. It verifies remote OCI config and manifest digests across both `overlay2` and `containerd-snapshotter`, warns or fails closed on `overlay2` per `require_containerd_snapshotter`, tears down the ephemeral container in `finally:`, and stays blocked by default in `prod` profiles.
- `OciLayoutCacheTransport` stages `oci_layout` bundles onto an outbound-only worker with zero store or registry credentials and reuses shared base layers lock-free in `NodeBlobCache`. It verifies the full OCI index, manifest, config, and layer hash chain before driver-aware `docker load` or `ctr images import`, and runs containers with `--pull=never`.
- `GcsStore.issue_presigned_read()` and `AzureStore.issue_presigned_read()` require pinned `?at=version:` or `?at=commit:` selectors and pin exact object `generation` or `versionid` in bounded-TTL read URLs matching `S3Store` and `LakefsStore`.
- `provrun.image_trivy_gate`, `provrun.image_grype_gate`, and `provrun.image_sbom_gate` scan immutable pinned targets, require `?at=commit:` pinned VEX files, block policy violations with `AccessDenied`, fail closed on scanner errors, and bind passing verdicts into both `image.yaml` and immutable commit metadata `provcat.admission`.
- Both `provc config set/delete stage` and `provui` `POST`/`DELETE /api/v1/catalog/elements` (`kind="stage"`) route through `Catalog.set_stage()` / `Catalog.delete_stage()`. They run deduplicated `provcat.stage_target_gate` and configured `"admit"` hooks atomically (including deleted stages on full-map updates and CAS locking on `etcd://`) and reject unverified, forged, stale, or disallowed `image://` promotions.
- `data://` commits run `"admit"` hooks (`kind="data"`) when configured and block schema, license, or PII violations before minting a commit ID.
- `just check`, `smalldocs render docs --strict`, and `smalldocs check docs` exit 0.

## 10. References

- [Spec 1: Cataloged container images, admission hooks, and core registry auth](image-catalog-spec.md)
- [Execution orchestrator and containerized runtime architecture spec](execution-runtime-architecture-spec.md)
- [Spec 1 - `code+pkg://` packaging and meta-harness orchestration](code-and-meta-harness-execution-spec.md)
- [Spec 2 - Context and data projection with brokered MCP](context-and-brokered-mcp-projection-spec.md)
- [System Nouns, URI Grammars, Resolution, and Local Folder Commits](nouns-and-uris-spec.md)
- `packages/provrun/src/provrun/secrets.py` (`SecretsManager`, `ChainedSecretsManager`, `SecretLease`, `VALID_CREDENTIAL_SCHEMES`)
- `packages/provrun/src/provrun/staging_transport.py` (`StagingManifest`, `RemoteStagingTransport`, `build_staging_manifest`, `redact_presigned_url`)
- `packages/provrun/src/provrun/docker_orchestrator.py` (`LocalDockerOrchestrator`, `verify_container_attestation`, `run_container_worker`)
- `packages/provrun/src/provrun/orchestrator.py` (`_NEVER_FORWARD_ENV_KEYS`, `build_worker_env`)
- `packages/provrun/src/provrun/models.py` (`ModelEndpoint`, `_VALID_CRED_PREFIXES`)
- `packages/provcat/src/provcat/node_cache.py` (`NodeBlobCache`, `materialize_from_blobs`, `assert_distinct_inodes`)
- `packages/provcat/src/provcat/cache.py` (`tree_digest`)
- `packages/provcat/src/provcat/hooks.py` (`SPOTS`, `Hooks`, `Context`, `Request`, `AccessDenied`)
- `packages/provcat/src/provcat/catalog.py` (`Catalog`, `issue_presigned_read`, `issue_presigned_read_for_snapshot`, `commit`)
- `packages/provcat/src/provcat/config.py` (`validate_config`, `YamlConfig`, `EtcdConfig`, `view`)
- `packages/provcat/src/provcat/cli.py` (`provc config set stage`)
- `packages/provcat/src/provcat/stores/` (`s3.py`, `lakefs.py`, `gcs.py`, `azure.py`)
- `packages/provevi/src/provevi/profiles.py` (`ProfilePolicy`, `resolve_profile`, `_check_control_loosening`)
- `packages/provui/src/provui/catalog_api.py` (`POST /api/v1/catalog/elements` `kind="stage"`, `_validate_and_save`)
- OCI Distribution Specification v1.1 and OCI Image Layout Specification v1.1
- Uncloud `unregistry` (`docker-pussh`) architecture
