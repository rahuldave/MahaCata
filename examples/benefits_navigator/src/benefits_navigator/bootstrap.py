"""Bootstrap a self-contained staging MahaCata workspace for the Benefits Navigator app.

Creates a rooted commit-capable provcat catalog, commits five synthetic CSV
tables and four plan summary documents, commits base and app governance
profiles, registers ``project://acme/benefits/staging/navigator``, commits
``experiment://acme/benefits/staging/navigator/online-staging`` and its canary,
registers ``app://acme/benefits/staging/navigator/web`` bound to
``workflow:benefits_v1``, and writes scrypt-hashed ``users.yaml`` (mode 0600)
plus SQLite evidence and execution databases.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from provcat import Catalog, StoreError, YamlConfig
from provevi import (
    AppManifest,
    Experiment,
    ProjectManifest,
    SqliteStore,
    read_experiment,
    write_app,
    write_experiment,
    write_profile,
    write_project,
)
from provrun import CodeManifest, CodeSource, ContainerRuntime, LocalUvRuntime, SqliteExecutionStore, write_code_pkg
from provui.auth import UserRecord, hash_password, save_users_file
from provui.identity import Principal

from .schema import (
    APP_URI,
    CANARY_EXPERIMENT_URI,
    CODE_PKG_URI,
    DATA_INPUT_URIS,
    EXPERIMENT_URI,
    PROFILE_URI,
    PROJECT_URI,
    WORKFLOW_TOOLS,
)

__all__ = [
    "BASE_PROFILE_URI",
    "DATA_INPUT_URIS",
    "SYNTHETIC_PLANS",
    "SYNTHETIC_TABLES",
    "WorkspacePaths",
    "bootstrap_workspace",
]

BASE_PROFILE_URI = "profile://acme/benefits/staging/base-app"

SYNTHETIC_TABLES: dict[str, str] = {
    "members.csv": (
        "member_id,plan_id,member_name,region\n"
        "M001,acme_gold_ppo_2026,Jordan Patel,northeast\n"
        "M002,acme_silver_hmo_2026,Morgan Chen,midwest\n"
        "M003,acme_bronze_hdhp_2026,Taylor Brooks,west\n"
        "M004,acme_platinum_epo_2026,Casey Rivera,south\n"
    ),
    "benefit_config.csv": (
        "plan_id,service_category,in_network_copay,out_of_network_covered,"
        "out_of_network_coinsurance,prior_auth_required,visit_limit\n"
        "acme_gold_ppo_2026,Physical Therapy,35,true,0.30,false,20\n"
        "acme_silver_hmo_2026,Physical Therapy,40,false,1.00,false,15\n"
        "acme_bronze_hdhp_2026,Physical Therapy,45,true,0.40,false,12\n"
        "acme_platinum_epo_2026,Physical Therapy,25,false,1.00,true,30\n"
    ),
    "eligibility.csv": (
        "member_id,plan_id,active,effective_date,termination_date\n"
        "M001,acme_gold_ppo_2026,true,2026-01-01,2026-12-31\n"
        "M002,acme_silver_hmo_2026,true,2026-01-01,2026-12-31\n"
        "M003,acme_bronze_hdhp_2026,true,2026-01-01,2026-12-31\n"
        "M004,acme_platinum_epo_2026,true,2026-01-01,2026-12-31\n"
    ),
    "provider_directory.csv": (
        "provider_id,provider_name,specialty,in_network\n"
        "P001,Acme Metro Physical Therapy,Physical Therapy,true\n"
        "P002,Summit Out-of-Network Rehab,Physical Therapy,false\n"
    ),
    "accumulators.csv": (
        "member_id,plan_year,deductible_met_usd,out_of_pocket_usd,pt_visits_used\n"
        "M001,2026,600,900,4\n"
        "M002,2026,250,400,2\n"
        "M003,2026,1200,1400,1\n"
        "M004,2026,100,200,0\n"
    ),
}

SYNTHETIC_PLANS: dict[str, str] = {
    "acme_gold_ppo_2026.txt": (
        "## Plan Summary\n"
        "Acme Gold PPO 2026 covers outpatient rehabilitation services across participating clinics.\n\n"
        "## Physical Therapy\n"
        "In-network outpatient physical therapy copay is $35 per visit up to 20 visits per plan year.\n"
        "Out-of-network physical therapy is subject to 30% coinsurance after the annual deductible.\n"
    ),
    "acme_silver_hmo_2026.txt": (
        "## Plan Summary\n"
        "Acme Silver HMO 2026 requires care from participating in-network providers.\n\n"
        "## Physical Therapy\n"
        "In-network outpatient physical therapy copay is $40 per visit up to 15 visits per plan year.\n"
        "Routine out-of-network physical therapy is excluded under this HMO plan.\n"
    ),
    "acme_bronze_hdhp_2026.txt": (
        "## Plan Summary\n"
        "Acme Bronze HDHP 2026 is a synthetic demonstration plan illustrating document drift.\n\n"
        "## Physical Therapy\n"
        "In-network outpatient physical therapy copay is $60 per visit up to 12 visits per plan year.\n"
        "Contact benefits administration if structured tables differ from this summary.\n"
    ),
    "acme_platinum_epo_2026.txt": (
        "## Plan Summary\n"
        "Acme Platinum EPO 2026 covers participating providers with clinical review.\n\n"
        "## Physical Therapy\n"
        "In-network outpatient physical therapy copay is $25 per visit and requires prior authorization.\n"
    ),
}


@dataclass(frozen=True)
class WorkspacePaths:
    """Paths and committed catalog pins created by ``bootstrap_workspace``."""

    root: Path
    catalog_config: Path
    catalog_cache: Path
    evidence_db: Path
    executions_db: Path
    runs_root: Path
    users_file: Path
    profile_pin: str
    experiment_pin: str
    data_commit: str
    code_pkg_pin: str = ""


def _commit_if_changed(fs: Any, folder_uri: str, *, message: str) -> str:
    """Commit folder_uri or return its existing pinned commit when nothing changed."""
    try:
        return str(fs.commit(folder_uri, message=message))
    except StoreError as exc:
        if "nothing to commit" not in str(exc).lower():  # pragma: no cover - real storage error
            raise
        return str(fs.pin(folder_uri))


def _ensure_profile(cat: Catalog, uri: str, doc: dict[str, Any], *, message: str) -> str:
    """Commit profile.yaml at uri or return its existing commit pin when unchanged."""
    try:
        pin, _ = write_profile(cat, uri, doc, message=message)
        return pin
    except StoreError as exc:
        if "nothing to commit" not in str(exc).lower():  # pragma: no cover - real storage error
            raise
        return str(cat.fs(register=False).pin(uri))


def _ensure_experiment(cat: Catalog, uri: str, exp: Experiment, *, message: str) -> str:
    """Commit experiment.yaml at uri or return its existing commit pin when unchanged."""
    try:
        return write_experiment(cat, uri, exp, message=message).pin
    except StoreError as exc:
        if "nothing to commit" not in str(exc).lower():  # pragma: no cover - real storage error
            raise
        return read_experiment(cat, uri).pin


def bootstrap_workspace(
    workspace_dir: str | Path,  # Output folder holding catalog store, YAML config, SQLite DBs and users.yaml
    *,
    user_password: str = "demo-nav-pass-123",  # Demo password written into scrypt-hashed users.yaml
    operator_password: str = "demo-ops-pass-123",  # Operator password written into scrypt-hashed users.yaml
    container_image: str | None = None,  # Optional OCI image reference for single_container runs
    allow_unpinned_container: bool = False,  # Permit mutable :tag images (for lenient --runtime docker testing only)
) -> WorkspacePaths:  # Paths and pinned catalog URIs for the bootstrapped staging workspace
    """Create and seed a complete staging MahaCata workspace for Benefits Navigator.

    When ``container_image`` is set, strict staging runs default to ``single_container``
    instead of ``local_uv``, which requires a SHA-256 digest-pinned image (``@sha256:...``).
    Pass ``allow_unpinned_container=True`` only when testing mutable local tags in lenient mode.
    """
    if container_image and "@sha256:" not in container_image and not allow_unpinned_container:
        raise ValueError(
            "container_image in a staging workspace must be SHA-256 digest-pinned (@sha256:...) "
            "so strict web runs do not fail; pass allow_unpinned_container=True only for lenient local testing"
        )
    root = Path(workspace_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    store_root = root / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = root / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    runs_root = root / "runs"
    runs_root.mkdir(parents=True, exist_ok=True)
    catalog_config = root / "provcat.yaml"
    evidence_db = root / "evidence.db"
    executions_db = root / "executions.db"
    users_file = root / "users.yaml"

    cfg: dict[str, Any] = {
        "stores": {
            "local": {"driver": "file", "root": str(store_root), "versioned": True},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "app": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///apps/{org}/{domain}/{env}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
                "pass_selector": True,
            },
        },
        "cache": {"root": str(cache_root)},
    }
    if catalog_config.is_file():
        existing = yaml.safe_load(catalog_config.read_text(encoding="utf-8")) or {}
        if isinstance(existing, dict):
            merged = dict(existing)
            merged["stores"] = {**(existing.get("stores") or {}), **cfg["stores"]}
            merged["schemes"] = {**(existing.get("schemes") or {}), **cfg["schemes"]}
            merged["cache"] = {**(existing.get("cache") or {}), **cfg["cache"]}
            cfg = merged
    catalog_config.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(catalog_config, writable=True), cache_root=cache_root)

    # 1. Commit synthetic CSV tables and plan summary documents.
    fs = cat.fs(register=False)
    for filename, content in SYNTHETIC_TABLES.items():
        fs.pipe_file(f"data://acme/benefits/staging/tables/{filename}", content.encode("utf-8"))
    for filename, content in SYNTHETIC_PLANS.items():
        fs.pipe_file(f"data://acme/benefits/staging/plans/{filename}", content.encode("utf-8"))
    data_commit = _commit_if_changed(
        fs,
        "data://acme/benefits/staging",
        message="seed synthetic benefits tables and plan docs",
    )

    # 1b. Commit pure-stdlib benefits-v1 worker source tree and code.yaml under code+pkg://.
    pkg_src_dir = Path(__file__).resolve().parent
    src_files = {fname: (pkg_src_dir / fname).read_bytes() for fname in ("__init__.py", "workflow.py", "worker.py")}
    src_changed = False
    for fname, raw_bytes in src_files.items():
        uri = f"{CODE_PKG_URI}/source/src/benefits_navigator/{fname}"
        try:
            existing_bytes = fs.cat_file(uri)
        except Exception:
            existing_bytes = None
        if existing_bytes != raw_bytes:
            fs.pipe_file(uri, raw_bytes)
            src_changed = True
    src_commit_sha: str | None = None
    if not src_changed:
        try:
            existing_manifest = yaml.safe_load(fs.cat_file(f"{CODE_PKG_URI}/code.yaml").decode("utf-8")) or {}
            cand = str((existing_manifest.get("source") or {}).get("commit") or "").strip()
            if cand:
                src_commit_sha = cand
        except Exception:  # pragma: no cover - defensive fallback when code.yaml is absent or corrupt
            src_commit_sha = None
    if src_commit_sha is None:
        src_commit_uri = _commit_if_changed(
            fs,
            f"{CODE_PKG_URI}/source",
            message="commit benefits-v1 pure-stdlib worker source",
        )
        src_commit_sha = src_commit_uri.split("?at=commit:", 1)[1]
    code_manifest = CodeManifest(
        kind="workflow",
        name="benefits-v1",
        description="Deterministic physical therapy coverage check workflow over staged tables and plan summaries",
        source=CodeSource(
            repo=CODE_PKG_URI,
            commit=src_commit_sha,
            subdir="source",
            lockfile="",
        ),
        local_uv=LocalUvRuntime(
            python=">=3.11",
            entrypoint=("python", "-m", "benefits_navigator.worker"),
            sandbox="bwrap",
        ),
        container=(
            ContainerRuntime(
                image=container_image,
                entrypoint=("python", "-m", "benefits_navigator.worker"),
                attestation="mounted_source",
                user="1000:1000",
            )
            if container_image
            else None
        ),
        wire_protocol="provrun-worker-v1",
    )
    desired_code_yaml = yaml.safe_dump(code_manifest.to_dict(), sort_keys=False, allow_unicode=True).encode("utf-8")
    existing_code_yaml: bytes | None = None
    try:
        existing_code_yaml = fs.cat_file(f"{CODE_PKG_URI}/code.yaml")
    except Exception:
        existing_code_yaml = None
    if existing_code_yaml == desired_code_yaml:
        raw_pin = str(fs.pin(CODE_PKG_URI))
        sel = raw_pin.split("?at=", 1)[1] if "?at=" in raw_pin else ""
        code_pkg_pin = f"{CODE_PKG_URI}?at={sel}" if sel else CODE_PKG_URI
    else:
        code_pkg_pin, _ = write_code_pkg(
            cat, CODE_PKG_URI, code_manifest, message="commit benefits-v1 code.yaml manifest"
        )

    # 2. Commit base + app governance profiles.
    base_pin = _ensure_profile(
        cat,
        BASE_PROFILE_URI,
        {
            "sandbox": {"network_mode": "none"},
            "access": {
                "access_broker_required": True,
                "ambient_credentials_allowed": False,
                "allowed_schemes": ["data", "profile", "project", "app", "experiment", "run", "code+pkg"],
            },
            "evidence": {"bundle_required": True},
        },
        message="commit base staging app profile",
    )
    profile_pin = _ensure_profile(
        cat,
        PROFILE_URI,
        {
            "inheritance": {"parent": base_pin},
            "execution": {
                "allowed_backends": ["workflow"],
                "allowed_code_uris": [CODE_PKG_URI],
                "allowed_runtimes": ["bwrap", "sandbox_exec", "single_container"],
                "allow_dirty_code": False,
            },
            "tools": {"allowed_tools": list(WORKFLOW_TOOLS)},
            "surfaces": {
                "allowed_surface_types": ["react_app", "api"],
                "external_facing_allowed": True,
            },
        },
        message="commit benefits navigator staging profile",
    )

    # 3. Register project://, commit staging online & canary experiment:// folders, and register app://.
    write_project(
        cat,
        PROJECT_URI,
        ProjectManifest(
            kind="service",
            description="Synthetic Benefits Navigator staging service",
            owner="benefits-team@acme.example",
            default_experiment=EXPERIMENT_URI,
            canary_experiments=(CANARY_EXPERIMENT_URI,),
            experiments=(EXPERIMENT_URI, CANARY_EXPERIMENT_URI),
            supports_online=False,
        ),
    )
    experiment_pin = _ensure_experiment(
        cat,
        EXPERIMENT_URI,
        Experiment(
            kind="agent-eval",
            description="Online staging runs recorded from Benefits Navigator browser sessions",
            inputs=list(DATA_INPUT_URIS),
            metrics=["coverage", "escalation_recommended", "verified"],
            project=PROJECT_URI,
            type="online",
        ),
        message="commit staging online experiment",
    )
    _ensure_experiment(
        cat,
        CANARY_EXPERIMENT_URI,
        Experiment(
            kind="agent-eval",
            description="Canary staging experiment for Benefits Navigator rule updates",
            inputs=list(DATA_INPUT_URIS),
            metrics=["coverage", "escalation_recommended", "verified"],
            project=PROJECT_URI,
            type="canary",
        ),
        message="commit staging canary experiment",
    )
    write_app(
        cat,
        APP_URI,
        AppManifest(
            name="web",
            description="Benefits Navigator browser application surface",
            owner="benefits-team@acme.example",
            status="active",
            surfaces=("react_app", "api"),
            entrypoints=("benefits_navigator.web.app:app",),
            default_experiment=EXPERIMENT_URI,
            canary_experiments=(CANARY_EXPERIMENT_URI,),
            experiments=(EXPERIMENT_URI, CANARY_EXPERIMENT_URI),
            profile_uri=PROFILE_URI,
            profile_pin=profile_pin,
        ),
    )

    # 4. Initialize SQLite evidence/executions stores and scrypt-hashed users.yaml (atomic, mode 0600).
    SqliteStore(evidence_db, create=True)
    SqliteExecutionStore(executions_db)
    save_users_file(
        users_file,
        {
            "nav_user": UserRecord(
                principal=Principal(
                    id="nav_user",
                    actor="nav-user@acme.example",
                    display_name="Navigator Web User",
                    org="acme",
                    roles=("user", "researcher"),
                ),
                password_hash=hash_password(user_password),
            ),
            "operator": UserRecord(
                principal=Principal(
                    id="operator",
                    actor="operator@acme.example",
                    display_name="Platform Operator",
                    org="acme",
                    roles=("researcher", "systems", "compliance"),
                ),
                password_hash=hash_password(operator_password),
            ),
        },
    )

    return WorkspacePaths(
        root=root,
        catalog_config=catalog_config,
        catalog_cache=cache_root,
        evidence_db=evidence_db,
        executions_db=executions_db,
        runs_root=runs_root,
        users_file=users_file,
        profile_pin=profile_pin,
        experiment_pin=experiment_pin,
        data_commit=data_commit,
        code_pkg_pin=code_pkg_pin,
    )


def main(argv: list[str] | None = None) -> int:  # Process exit code (0 on success)
    """CLI entrypoint for bootstrapping a local Benefits Navigator staging workspace."""
    parser = argparse.ArgumentParser(description="Bootstrap a MahaCata staging workspace for Benefits Navigator.")
    parser.add_argument("--dir", required=True, help="Directory to create the catalog, DBs and users.yaml in.")
    parser.add_argument(
        "--container-image",
        default=None,
        help="Optional OCI image reference for code.yaml (strict staging requires @sha256:... unless overridden).",
    )
    parser.add_argument(
        "--allow-unpinned-container",
        action="store_true",
        help="Allow a mutable :tag container image in code.yaml for lenient --runtime docker testing.",
    )
    args = parser.parse_args(argv)
    paths = bootstrap_workspace(
        args.dir,
        container_image=args.container_image,
        allow_unpinned_container=args.allow_unpinned_container,
    )
    print(f"Bootstrapped Benefits Navigator staging workspace at {paths.root}")
    print(f"  catalog:     {paths.catalog_config}")
    print(f"  evidence_db: {paths.evidence_db}")
    print(f"  users_file:  {paths.users_file}")
    print(f"  profile_pin: {paths.profile_pin}")
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI entrypoint
    raise SystemExit(main())
