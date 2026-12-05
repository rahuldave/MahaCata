export type Role = "researcher" | "user" | "systems" | "compliance" | "executive";

export type SectionId = "dashboard" | "catalog" | "runs" | "evidence" | "tours" | "governance";

export type CatalogTab = "data" | "apps" | "config";

export const ROLES: readonly Role[] = ["researcher", "user", "systems", "compliance", "executive"];

export const SECTIONS: readonly { id: SectionId; label: string; phase: string }[] = [
  { id: "dashboard", label: "Dashboard", phase: "Phase 1" },
  { id: "catalog", label: "Catalog", phase: "Phase 2" },
  { id: "runs", label: "Runs & Experiments", phase: "Phase 3" },
  { id: "evidence", label: "Evidence", phase: "Phase 4" },
  { id: "tours", label: "Tutorials & Tours", phase: "Phase 1 / 3" },
  { id: "governance", label: "Governance & Settings", phase: "Phase 2 / 4" },
];

export interface Principal {
  id: string;
  actor: string;
  display_name: string;
  org: string;
  roles: Role[];
  primary_role: Role;
  groups: string[];
  auth_source: string;
}

export interface SessionResponse {
  principal: Principal;
  active_role: Role;
  available_roles: Role[];
  auth_provider: string;
}

export interface SystemHealth {
  status: string;
  phase: number;
  auth_provider: string;
  broker: string;
  catalog_backend?: string;
  catalog_location?: string;
  catalog_writable?: boolean;
  evidence_configured?: boolean;
  principal: Principal;
  grant: {
    id: string;
    policy: string;
    decision: string;
  };
}

export interface DashboardSummary {
  role: Role;
  title: string;
  focus: string;
  sections: SectionId[];
  available_roles: Role[];
  principal: Principal;
  broker_policy: string;
  grant_id: string;
  phase: number;
  tours_count: number;
  auth_provider: string;
}

export interface TourEntry {
  id: string;
  title: string;
  kind: "tutorial" | "tour";
  app_kind: "agent" | "workflow";
  default_app_uri: string;
  package: string;
  script: string;
  supports_online: boolean;
  summary: string;
}

export interface ToursResponse {
  tours: TourEntry[];
  execution_enabled: boolean;
  execution_note: string;
  grant_id: string;
}

export interface CatalogStore {
  name: string;
  driver: string;
  built_in: boolean;
  tenant: string | null;
  options: Record<string, unknown>;
  boundary: string;
  read_only: boolean;
  supports_commits: boolean;
  supports_branches: boolean;
  supports_merges: boolean;
  supports_log: boolean;
}

export interface CatalogScheme {
  name: string;
  parts: string[];
  rest: string | null;
  target: string;
  ref: string | null;
  tenant: string | null;
  match: Record<string, string>;
}

export interface CatalogEntry {
  prefix: string;
  target: string;
  ref: string | null;
  tenant: string | null;
}

export interface CatalogStage {
  uri: string;
  stage: string;
  target: string;
  tenant: string | null;
}

export interface CatalogConfigResponse {
  backend: string;
  location: string;
  writable: boolean;
  tenant: string | null;
  tenants: string[];
  stores: CatalogStore[];
  schemes: CatalogScheme[];
  entries: CatalogEntry[];
  stages: CatalogStage[];
  hooks: string[];
  grant_id: string;
}

export interface CatalogDataItem {
  uri: string;
  scheme: string;
  name: string;
  parent_uri: string | null;
  physical: string;
  kind: "file" | "folder";
  size: number | null;
  version: string | null;
  store: string;
  driver: string;
  read_only: boolean;
  stages: string[];
}

export interface CatalogRoot {
  uri: string;
  scheme: string;
  label: string;
  kind: "folder";
  source: string;
}

export interface CatalogItemsResponse {
  backend: string;
  location: string;
  writable: boolean;
  schemes: string[];
  items: CatalogDataItem[];
  roots: CatalogRoot[];
  truncated: boolean;
  grant_id: string;
}

export interface CatalogResolveResponse {
  logical: string;
  physical: string;
  via: string[];
  pinned: string | null;
  pin_error: string | null;
  store: string;
  driver: string;
  read_only: boolean;
  supports_commits: boolean;
  supports_branches: boolean;
  supports_merges: boolean;
  supports_log: boolean;
  grant_id: string;
}

export interface CatalogLsEntry {
  uri: string;
  name: string;
  kind: "file" | "folder";
  size: number | null;
  version: string | null;
}

export interface CatalogLsResponse {
  uri: string;
  physical: string;
  entries: CatalogLsEntry[];
  grant_id: string;
}

export interface CatalogCommit {
  id: string;
  message: string;
  time: string;
  parent: string | null;
  metadata: Record<string, string>;
}

export interface CatalogStatResponse {
  uri: string;
  physical: string;
  kind: "file" | "folder";
  size: number | null;
  version: string | null;
  store: string;
  driver: string;
  read_only: boolean;
  supports_commits: boolean;
  supports_branches: boolean;
  supports_merges: boolean;
  supports_log: boolean;
  commits: CatalogCommit[];
  log_error: string | null;
  grant_id: string;
}

export interface CatalogCatResponse {
  uri: string;
  physical: string;
  bytes_read: number;
  truncated: boolean;
  is_text: boolean;
  text: string | null;
  content_b64: string | null;
  sample_sha256: string;
  complete_sha256: string | null;
  grant_id: string;
}

export interface PermissionSummary {
  role: string;
  action: string;
  decision: string;
  reason: string;
  policy: string;
}

export interface CatalogPermissionsResponse {
  resource: string;
  kind: string;
  broker: string;
  read_only: boolean;
  effective: PermissionSummary[];
  scope: {
    tenant: string | null;
    store: { name: string; driver: string; boundary: string } | null;
    hooks: string[];
    config_writable: boolean;
  };
  policy_rules: unknown[];
  policy_placeholder: string;
  grant_id: string;
}

export interface DeleteElementResponse {
  dry_run: boolean;
  kind: string;
  target?: string;
  deleted?: string;
  stage?: string | null;
  affected?: string[];
  grant_id: string;
}

export interface AppManifest {
  kind: "agent" | "eval" | "workflow" | "service";
  description: string;
  owner: string;
  default_experiment: string | null;
  canary_experiments: string[];
  experiments: string[];
  agents: string[];
  entrypoint: string;
  supports_online: boolean;
}

export interface PinnedApp {
  uri: string;
  sha256: string;
  tenant?: string | null;
  app: AppManifest;
}

export interface AppsListResponse {
  configured: boolean;
  writable?: boolean;
  apps: PinnedApp[];
  errors?: { uri: string; error: string }[];
  grant_id: string;
}

export interface AppShowResponse {
  app: PinnedApp;
  commits: CatalogCommit[];
  grant_id: string;
}

export interface RegisterTourAppsResponse {
  registered: PinnedApp[];
  count: number;
  org: string;
  team: string;
  env: string;
  grant_id: string;
}

export interface LineageInput {
  seq: number;
  uri: string;
  pinned: string | null;
  sha256: string | null;
  agent_path: string | null;
}

export interface LineageRun {
  run_id: string;
  status: string;
  actor: string | null;
  org: string | null;
  domain: string | null;
  env: string | null;
  agent_id: string | null;
  experiment_id: string | null;
  experiment_pin: string | null;
  started_at: string | null;
  ended_at: string | null;
  inputs: LineageInput[];
}

export interface LineageResponse {
  uri: string;
  configured: boolean;
  runs: LineageRun[];
  note?: string;
  grant_id: string;
}
