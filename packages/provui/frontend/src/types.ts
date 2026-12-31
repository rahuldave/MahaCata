export type Role = "researcher" | "user" | "systems" | "compliance" | "executive";

export type SectionId =
  | "dashboard"
  | "projects"
  | "apps"
  | "waits"
  | "experiments"
  | "evaluations"
  | "data"
  | "audit"
  | "systems"
  | "models"
  | "agents"
  | "images"
  | "profiles";

export const ROLES: readonly Role[] = ["researcher", "user", "systems", "compliance", "executive"];

export const SECTIONS: readonly { id: SectionId; label: string; path: string }[] = [
  { id: "dashboard", label: "Dashboard", path: "/" },
  { id: "waits", label: "Approvals & Forms", path: "/waits" },
  { id: "projects", label: "Projects", path: "/projects" },
  { id: "apps", label: "Apps", path: "/apps" },
  { id: "experiments", label: "Experiments", path: "/experiments" },
  { id: "evaluations", label: "Eval Workbench", path: "/evaluations" },
  { id: "audit", label: "Audit & Runs", path: "/audit" },
];

export const REGISTRY_SECTIONS: readonly { id: SectionId; label: string; path: string }[] = [
  { id: "data", label: "Data", path: "/data" },
  { id: "models", label: "Models", path: "/models" },
  { id: "agents", label: "Agents", path: "/agents" },
  { id: "images", label: "Images", path: "/images" },
  { id: "profiles", label: "Profiles", path: "/profiles" },
];

export const PLATFORM_SECTIONS: readonly { id: SectionId; label: string; path: string }[] = [
  { id: "systems", label: "Systems", path: "/systems" },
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
  jobs_configured?: boolean;
  mlflow_configured?: boolean;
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
  sections: string[];
  available_roles: Role[];
  principal: Principal;
  broker_policy: string;
  grant_id: string;
  phase: number;
  tours_count: number;
  auth_provider: string;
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

export interface ProjectManifest {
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

export interface ProjectRecord {
  uri: string;
  sha256: string;
  tenant?: string | null;
  project: ProjectManifest;
}

export interface ProjectsListResponse {
  configured: boolean;
  writable?: boolean;
  projects: ProjectRecord[];
  errors?: { uri: string; error: string }[];
  grant_id: string;
}

export interface ProjectShowResponse {
  project: ProjectRecord;
  commits: CatalogCommit[];
  grant_id: string;
}

export interface ProjectAppRecord {
  app_uri: string;
  uri?: string;
  project_uri: string;
  name: string;
  description: string;
  owner: string;
  default_experiment?: string | null;
  canary_experiments?: string[];
  experiments?: string[];
  profile_uri: string | null;
  profile_pin: string | null;
  surfaces: string[];
  entrypoints: string[];
  status: string;
  input_schema?: Record<string, unknown> | null;
  ui_doc?: string | null;
  ui_doc_ast?: UiDocAst | null;
  sha256?: string;
  tenant?: string | null;
  created_at?: string;
  updated_at?: string;
}

export interface ProjectAppsListResponse {
  configured: boolean;
  apps: ProjectAppRecord[];
  grant_id: string;
}

export interface RegisterTourProjectsResponse {
  registered: ProjectRecord[];
  count: number;
  org: string;
  domain: string;
  env: string;
  grant_id: string;
}

export interface RunSummary {
  run_id: string;
  execution_id?: string | null;
  run_kind?: string;
  status: string;
  actor: string | null;
  org: string | null;
  domain: string | null;
  env: string | null;
  mode: string | null;
  project_uri?: string | null;
  project_sha256?: string | null;
  app_uri: string | null;
  app_sha256: string | null;
  profile_pin?: string | null;
  agent_id: string | null;
  spec_sha256: string | null;
  experiment_id: string | null;
  experiment_pin: string | null;
  experiment_sha256: string | null;
  parent_run: string | null;
  session_id?: string | null;
  surface?: string | null;
  started_at: string | null;
  ended_at: string | null;
  pinned_bundle: string | null;
  model: string | null;
  backend: string | null;
  agent: string | null;
}

export interface ExperimentSummary {
  id: string;
  uri: string;
  project?: string | null;
  app: string | null;
  type: string | null;
  first_run: string | null;
  created_at: string | null;
  versions: number;
  runs: number;
}

export interface AppRunsResponse {
  uri: string;
  configured: boolean;
  experiments: ExperimentSummary[];
  runs: RunSummary[];
  grant_id: string;
}

export interface ExperimentsListResponse {
  configured: boolean;
  experiments: ExperimentSummary[];
  types: string[];
  apps: string[];
  grant_id: string;
}

export interface ExperimentVersionDetail {
  pin: string;
  sha256: string;
  app: string | null;
  type: string | null;
  first_run: string | null;
  created_at: string | null;
  run_count: number;
  runs: RunSummary[];
}

export interface ExperimentDetailResponse {
  experiment: {
    id: string;
    uri: string;
    project?: string | null;
    app: string | null;
    type: string | null;
    first_run: string | null;
    created_at: string | null;
    latest_pin: string | null;
    manifest: {
      kind: string;
      description: string;
      inputs: string[];
      metrics: string[];
      project?: string;
      app?: string;
      type?: string;
    } | null;
  };
  versions: ExperimentVersionDetail[];
  runs: RunSummary[];
  comparable: ExperimentSummary[];
  grant_id: string;
}

export interface ExperimentCompareResponse {
  experiments: {
    id: string;
    uri: string;
    project?: string | null;
    app: string | null;
    type: string | null;
    version_count: number;
    run_count: number;
  }[];
  compatibility: string;
  runs: RunSummary[];
  grant_id: string;
}

export interface RunsListResponse {
  configured: boolean;
  runs: RunSummary[];
  total: number;
  grant_id: string;
}

export interface RunInputItem {
  seq: number;
  uri: string;
  pinned: string | null;
  sha256: string | null;
  agent_path: string | null;
}

export interface RunAccessItem {
  seq: number;
  time: string;
  decision: string;
  uri: string;
  grant_id: string | null;
  mode: string | null;
  reason: string | null;
}

export interface RunEventItem {
  seq: number;
  time: string;
  type: string;
  component: string | null;
  actor: string | null;
  confidence: string;
  refs: string[];
  data: Record<string, unknown>;
}

export interface RunDetailResponse {
  run: RunSummary;
  inputs: RunInputItem[];
  access: RunAccessItem[];
  events: RunEventItem[];
  grant_id: string;
}

export interface RunVerifyResponse {
  run_id: string;
  ok: boolean;
  problems: string[];
  pinned: string | null;
  experiment: string | null;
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

export interface ExecutionRecord {
  execution_id: string;
  kind: string;
  orchestrator_name: string;
  topology: string;
  status: string;
  run_id: string | null;
  run_ids: string[];
  requested_by: string;
  app_uri: string | null;
  experiment_uri: string | null;
  parent_run: string | null;
  started_at: string | null;
  finished_at: string | null;
  exit_code: number | null;
  result: Record<string, unknown> | null;
  error: string | null;
  source: string;
  metadata: Record<string, unknown>;
}

export interface ExecutionsListResponse {
  configured: boolean;
  orchestrator: string | null;
  max_concurrent_jobs: number;
  running_count: number;
  executions: ExecutionRecord[];
  grant_id: string;
}

export interface ExecutionDetailResponse {
  execution: ExecutionRecord;
  log_tail: string[];
  grant_id: string;
}

export interface ReconcileExecutionsResponse {
  reconciled_executions: ExecutionRecord[];
  grant_id: string;
}

export interface CreateRunPayload {
  yaml?: string;
  run?: Record<string, unknown>;
  agent?: Record<string, unknown>;
  project?: string | null;
  app?: string | null;
  experiment?: string | null;
  telemetry?: Record<string, unknown> | null;
  parent_run?: string | null;
  session_id?: string | null;
  profile_pin?: string | null;
  surface?: string | null;
  external_facing?: boolean;
  runtime?: string | null;
  mode?: string | null;
  dry_run?: boolean;
  mock_response?: string | null;
  live_level?: "names" | "usage" | "bodies";
}

export interface CreateRunResponse {
  execution_id?: string;
  status?: string;
  execution?: ExecutionRecord;
  dry_run?: boolean;
  run_file?: Record<string, unknown>;
  parent_run?: string | null;
  live_level?: string | null;
  telemetry_policy_sha256?: string;
  grants?: { resource: string; decision: string; policy: string }[];
  grant_id: string;
}

export interface RerunInputItem {
  uri: string;
  name?: string;
}

export interface RerunSpecResponse {
  run_id: string;
  parent_run: string;
  run_file: {
    run: {
      org?: string;
      domain?: string;
      env?: string;
      actor?: string;
      bundle_scheme?: string;
      mode?: string;
      profile_pin?: string;
      allow?: string[];
      [key: string]: unknown;
    };
    agent: {
      name?: string;
      backend?: string;
      model?: string;
      prompt?: string;
      instructions?: string;
      inputs?: Array<string | RerunInputItem>;
      tools?: string[];
      stream?: boolean;
      [key: string]: unknown;
    };
    project?: string;
    app?: string;
    experiment?: string;
    profile_pin?: string;
  };
  yaml: string;
  grant_id: string;
}

export interface ExperimentDiffResponse {
  left: { uri: string; pin: string; sha256: string; experiment: Record<string, unknown>; yaml: string };
  right: { uri: string; pin: string; sha256: string; experiment: Record<string, unknown>; yaml: string };
  changes: { field: string; left: unknown; right: unknown }[];
  unified_diff: string;
  grant_id: string;
}

export interface AgentSummary {
  id: string;
  first_run: string | null;
  created_at: string | null;
  versions: number;
  runs: number;
}

export interface AgentsListResponse {
  configured: boolean;
  agents: AgentSummary[];
  grant_id: string;
}

export interface AgentDetailResponse {
  agent: {
    id: string;
    org: string;
    domain: string;
    env: string;
    name: string;
    first_run: string | null;
    created_at: string | null;
    versions: {
      spec_sha256: string;
      settings: Record<string, unknown>;
      first_run: string | null;
      created_at: string | null;
      runs: string[];
    }[];
  };
  grant_id: string;
}

export interface RunTourResponse {
  execution_id: string;
  tour_id: string;
  status: string;
  execution: ExecutionRecord;
  grant_id: string;
}

export interface LiveFeedItem {
  n?: number;
  type: string;
  event?: string;
  seq?: number;
  time?: string;
  run_id?: string;
  execution_id?: string;
  wait_id?: string;
  wait_key?: string;
  kind?: string;
  status?: string;
  text?: string;
  component?: string;
  refs?: string[];
  data?: Record<string, unknown>;
  exit_code?: number;
  setup?: string;
  question?: string;
  skipped?: boolean;
  ok?: boolean;
  error?: string;
  assessment?: EvalAssessment;
}

export interface EvidenceEventDetail {
  seq: number;
  time: string;
  type: string;
  component: string | null;
  actor: string | null;
  confidence: string;
  refs: string[];
  prev: string | null;
  payload: string | null;
  data: Record<string, unknown>;
  full_data?: Record<string, unknown>;
}

export interface EvidenceSpanItem {
  span_id: string;
  parent_span_id: string | null;
  trace_id: string | null;
  seq: number;
  name: string;
  type: string;
  component: string;
  library: string;
  model: string | null;
  tool: string | null;
  status: string;
  input_tokens: number | null;
  output_tokens: number | null;
  first_token_ms: number | null;
  depth: number;
  offset_ms: number;
  duration_ms: number;
}

export interface EvidenceAccessItem {
  seq: number;
  time?: string | null;
  uri: string;
  decision: string;
  mode?: string | null;
  reason?: string | null;
  grant_id?: string | null;
  policy?: string | null;
  expires_at?: string | null;
}

export interface EvidenceInputItem {
  seq: number;
  uri: string;
  pinned?: string | null;
  sha256?: string | null;
  agent_path?: string | null;
  role?: string | null;
  verified: boolean;
  unchanged: boolean | null;
}

export interface EvidenceOutputItem {
  seq: number;
  path: string;
  rel_path: string | null;
  size: number | null;
  sha256: string | null;
  uri: string | null;
  available: boolean;
}

export interface EvidenceTelemetrySummary {
  policy_sha256: string | null;
  policy_source: string | null;
  destinations: Record<string, unknown>[];
  live: Record<string, unknown> | null;
  variables: Record<string, unknown>;
  overridden: Record<string, unknown>;
  redirects: unknown[];
  imported_before: string[];
  init_problems: unknown[];
  blocked_events: { seq: number; time: string; component: string; data: Record<string, unknown> }[];
  problem_events: { seq: number; time: string; component: string; data: Record<string, unknown> }[];
}

export interface RuntimeInventoryPackage {
  ecosystem: string;
  name: string;
  version: string;
}

export interface RuntimeInventoryImageSection {
  uri: string | null;
  digest: string | null;
  image_id: string | null;
  lineage?: {
    source_code?: string | null;
    dockerfile?: string | null;
    lockfile_sha256?: string | null;
    base_image?: string | null;
  } | null;
}

export interface RuntimeInventoryCodePkgSection {
  uri: string | null;
  sha256: string | null;
  lockfile: string | null;
}

export interface RuntimeInventoryDocument {
  schema_version?: number | null;
  runtime_kind: string;
  image?: RuntimeInventoryImageSection | null;
  code_pkg?: RuntimeInventoryCodePkgSection | null;
  os: string;
  arch: string;
  interpreters: Record<string, string | null>;
  packages: RuntimeInventoryPackage[];
  path_executables: string[];
  tools_manifest?: Record<string, unknown> | null;
  scanners?: unknown[] | null;
}

export interface EvidenceRuntimeInventory {
  seq: number;
  time: string;
  sha256: string;
  payload_sha256: string | null;
  available: boolean;
  redacted: boolean;
  inventory: RuntimeInventoryDocument | null;
  error: string | null;
}

export interface EvidenceCodeTurnLinkedCall {
  seq: number;
  time: string;
  type: "tool_called" | "model_called";
  confidence: string;
  component: string | null;
  code_turn_id: string;
  payload: string | null;
  data: Record<string, unknown>;
}

export interface EvidenceCodeTurn {
  seq: number;
  time: string;
  orphan: boolean;
  code_turn_id: string | null;
  turn_index: number | null;
  lang: string | null;
  exit_code: number | null;
  timed_out: boolean;
  duration_ms: number | null;
  stdout_bytes: number | null;
  stderr_bytes: number | null;
  truncated_inline: boolean;
  script_sha256: string | null;
  stdout_sha256: string | null;
  stderr_sha256: string | null;
  stdout_path: string | null;
  stderr_path: string | null;
  container_recycled: boolean | null;
  warnings: string[];
  payload: string | null;
  linked_calls: EvidenceCodeTurnLinkedCall[];
}

export interface EvidenceWorkspaceResponse {
  run: RunSummary;
  child_runs: RunSummary[];
  has_bodies_access: boolean;
  mlflow_available: boolean;
  mlflow_level: string;
  events: EvidenceEventDetail[];
  spans: EvidenceSpanItem[];
  total_duration_ms: number;
  access: EvidenceAccessItem[];
  inputs: EvidenceInputItem[];
  outputs: EvidenceOutputItem[];
  telemetry: EvidenceTelemetrySummary;
  runtime_inventory?: EvidenceRuntimeInventory | null;
  code_turns?: EvidenceCodeTurn[];
  grant_id: string;
}

export interface EvidencePayloadResponse {
  run_id: string;
  sha256: string;
  content: unknown;
  size: number;
  truncated: boolean;
  grant_id: string;
}

export interface EvidenceOutputPreviewResponse {
  run_id: string;
  path: string;
  size: number;
  sha256: string | null;
  truncated: boolean;
  is_text: boolean;
  text: string | null;
  grant_id: string;
}

export interface EvidenceVerifyResponse extends RunVerifyResponse {
  bundle?: string | null;
  require_bundle?: boolean;
}

export interface EvidenceMlflowResponse {
  run_id: string;
  destination: string;
  level: string;
  tracking_uri: string;
  experiment_id: string;
  mlflow_run_id: string;
  trace_id: string | null;
  spans: number;
  assessments: number;
  replaced: string[];
  grant_id: string;
}

export interface EvidenceReplayResponse {
  run_id: string;
  level: string;
  items: LiveFeedItem[];
  total: number;
  truncated: boolean;
  unsealed?: boolean;
  warning?: string | null;
  grant_id: string;
}

export interface EvalAgreementStat {
  n: number;
  observed_agreement: number | null;
  expected_agreement: number | null;
  kappa: number | null;
  labels: string[];
  confusion_matrix: Record<string, Record<string, number>>;
}

export interface EvalLeaderboardRow {
  agent_id: string | null;
  model: string | null;
  experiment_id: string | null;
  runs: number;
  completed: number;
  failed: number;
  composite_score: number | null;
  mean_scores: Record<string, number>;
  elo_rating: number | null;
  elo_matches: number;
  cost_usd: number;
  saved_cache_cost_usd: number;
  input_tokens: number;
  output_tokens: number;
  cached_tokens: number;
  reasoning_tokens: number;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  sample_run_ids: string[];
}

export interface EvalLeaderboardResponse {
  rows: EvalLeaderboardRow[];
  metrics: string[];
  agreement: Record<string, EvalAgreementStat>;
  totals: {
    total_runs: number;
    status_counts: Record<string, number>;
    tokens: {
      input_tokens: number;
      output_tokens: number;
      cached_tokens: number;
      reasoning_tokens: number;
    };
    cost: {
      total_cost_usd: number;
      saved_cache_cost_usd: number;
    };
    latency_ms: {
      count: number;
      p50: number | null;
      p95: number | null;
    };
  };
  group_by: "agent" | "model";
  grant_id: string;
}

export interface EvalAssessment {
  id: string;
  target_kind: string;
  target_id: string;
  run_id?: string | null;
  name: string;
  value: unknown;
  rationale: string | null;
  source: string;
  created_by: string | null;
  created_at: string | null;
  metadata: Record<string, unknown>;
}

export interface EvalRunSnippet {
  run_id: string;
  agent_id: string | null;
  model: string | null;
  experiment_id: string | null;
  status: string | null;
  actor: string | null;
  prompt: string | null;
  output: string | null;
}

export interface EvalAssessmentsResponse {
  assessments: EvalAssessment[];
  runs: EvalRunSnippet[];
  agreement: Record<string, EvalAgreementStat>;
  grant_id: string;
}

export interface EvalPairwiseVote {
  id: string;
  experiment_id: string | null;
  question_key: string | null;
  run_a: string;
  run_b: string;
  winner: "a" | "b" | "tie" | "both_bad";
  rationale: string | null;
  created_by: string | null;
  created_at: string;
}

export interface EvalBlindCandidate {
  label: string;
  run_id: string;
  output: string;
}

export interface EvalBlindPair {
  experiment: string | null;
  question_key: string | null;
  prompt: string | null;
  candidate_a: EvalBlindCandidate;
  candidate_b: EvalBlindCandidate;
}

export interface EvalEloRow {
  player: string;
  rating: number;
  matches: number;
  wins: number;
  losses: number;
  ties: number;
  both_bad: number;
}

export interface EvalPairwiseResponse {
  votes: EvalPairwiseVote[];
  elo: EvalEloRow[];
  next_pair: EvalBlindPair | null;
  grant_id: string;
}

export interface EvalFilters {
  question?: string;
  model?: string;
  setup?: string;
  input?: string;
  status?: string;
  judge?: string;
  verdict?: string;
  disagree?: string;
  elo_status?: string;
  saved_filter?: string;
}

export interface EvalRunInputItem {
  seq?: number;
  uri: string;
  pinned?: string | null;
  sha256?: string | null;
  agent_path?: string | null;
  redacted: boolean;
  grant_id?: string;
  policy?: string;
}

export interface EvalRunItem {
  run_id: string;
  run_kind?: string;
  parent_run?: string | null;
  depends_on_runs?: string[];
  agent_id: string | null;
  setup: string;
  model: string;
  experiment_id: string | null;
  status: string | null;
  actor: string | null;
  started_at: string | null;
  ended_at: string | null;
  latency_ms: number | null;
  pinned_bundle?: string | null;
  model_pinned?: string | null;
  prompt_pinned?: string | null;
  question_key: string;
  tokens: {
    input_tokens: number;
    output_tokens: number;
    cached_tokens: number;
    reasoning_tokens: number;
  };
  cost_usd: number;
  saved_cache_cost_usd: number;
  inputs: EvalRunInputItem[];
  scores: Record<string, number>;
  composite_score: number | null;
  assessments: EvalAssessment[];
  disagree: boolean;
  elo_votes: number;
  bodies_redacted: boolean;
  prompt: string | null;
  instructions: string | null;
  output: string | null;
}

export interface EvalRunsResponse {
  runs: EvalRunItem[];
  total: number;
  facets: {
    questions: string[];
    models: string[];
    setups: string[];
    inputs: string[];
    statuses: string[];
    judges: string[];
  };
  dag_edges: Array<{ from: string; to: string }>;
  win_matrix: Record<string, Record<string, { wins: number; losses: number; ties: number }>>;
  grant_id: string;
}

export interface EvalTraceSpan {
  seq: number | null;
  type: string;
  component: string | null;
  time: string | null;
  offset_ms: number;
  duration_ms: number | null;
  span_id: string | null;
  parent_span_id: string | null;
  model: string | null;
  tool: string | null;
  finish_reason: string | null;
  payload_sha: string | null;
  input_tokens?: number;
  output_tokens?: number;
  cached_tokens?: number;
  reasoning_tokens?: number;
  cost_usd?: number;
  saved_cache_cost_usd?: number;
  messages?: unknown;
}

export interface EvalRunTraceResponse {
  run_id: string;
  status: string | null;
  agent_id: string | null;
  model: string;
  trace_id: string | null;
  spans: EvalTraceSpan[];
  totals: {
    input_tokens: number;
    output_tokens: number;
    cached_tokens: number;
    reasoning_tokens: number;
    cost_usd: number;
    saved_cache_cost_usd: number;
  };
  messages_included: boolean;
  messages_redacted: boolean;
  mlflow: { configured: boolean; tracking_uri: string | null };
  grant_id: string;
}

export interface EvalJudgeTraceEntry {
  run_id: string;
  redacted: boolean;
  reason?: string;
  status?: string | null;
  agent_id?: string | null;
  model?: string;
  trace_id?: string | null;
  spans?: EvalTraceSpan[];
  totals?: EvalRunTraceResponse["totals"];
  messages_included?: boolean;
  messages_redacted?: boolean;
  mlflow?: { configured: boolean; tracking_uri: string | null };
}

export interface EvalJudgeTraceResponse {
  run_id: string;
  judge_traces: EvalJudgeTraceEntry[];
  grant_id: string;
}

export interface LintIssue {
  severity: "error" | "warning";
  path: string;
  message: string;
}

export interface EvalSweepDagNode {
  id: string;
  kind: "root" | "dependent" | "standalone";
  depends_on: string[];
  inputs: string[];
}

export interface EvalSweepDagEdge {
  from: string;
  to: string;
}

export interface EvalSweepDag {
  nodes: EvalSweepDagNode[];
  edges: EvalSweepDagEdge[];
  order: string[];
  mermaid: string;
}

export interface LintResultResponse {
  ok: boolean;
  issues: LintIssue[];
  dag?: EvalSweepDag | null;
  grant_id: string;
}

export interface EvalConfigResponse {
  experiment: string;
  pinned: string | null;
  writable: boolean;
  supports_commit: boolean;
  experiment_yaml: string;
  experiment_doc: Record<string, unknown> | null;
  sweep_yaml: string;
  sweep_doc: Record<string, unknown> | null;
  dag?: EvalSweepDag | null;
  grant_id: string;
}

export interface ScopedAssetReadResponse {
  uri: string;
  pinned: string;
  content: string;
  size: number;
  sha256: string;
  writable: boolean;
  supports_commit: boolean;
  grant_id: string;
}

export interface ScopedAssetSaveResponse {
  uri: string;
  pinned: string;
  size: number;
  sha256: string;
  grant_id: string;
}

export interface SavedFilterRecord {
  name: string;
  uri: string;
  description: string;
  filters: EvalFilters;
  created_by?: string | null;
}

export interface SavedFiltersResponse {
  experiment: string;
  writable: boolean;
  saved_filters: SavedFilterRecord[];
  grant_id: string;
}

export interface JudgeProgressionRow {
  experiment_pin: string;
  metric_name: string;
  judge: string;
  judge_mode: string;
  count: number;
  mean_score: number | null;
  pass_rate: number | null;
  kappa: number | null;
  agreement_pairs: number;
  latest_at: string | null;
}

export interface JudgeProgressionResponse {
  progression: JudgeProgressionRow[];
  grant_id: string;
}

export interface RegistryPermissionsMatrix {
  resource: string;
  broker: string;
  read_only: boolean;
  effective: PermissionSummary[];
}

export interface RegistryRunRow {
  run_id: string;
  status: string;
  actor: string;
  org: string;
  domain: string;
  env: string;
  mode: string;
  agent_id: string | null;
  spec_sha256: string | null;
  experiment_id: string | null;
  experiment_pin: string | null;
  project_uri?: string | null;
  app_uri?: string | null;
  profile_pin?: string | null;
  started_at: string | null;
  ended_at: string | null;
}

export interface ModelSummaryItem {
  uri: string;
  name: string;
  store: string;
  driver: string;
  read_only: boolean;
  valid: boolean;
  error: string | null;
  provider: string | null;
  pinned_model_id: string | null;
  backend: string | null;
  endpoint_kind: string | null;
  credential_ref: string | null;
  pricing_usd_per_1m: Record<string, number>;
  allowed_envs: string[];
  data_classification_max: string | null;
  sha256: string | null;
  run_count: number;
  exact_run_count: number;
  pinned_id_run_count: number;
  cost_usd: number;
}

export interface ModelsListResponse {
  models: ModelSummaryItem[];
  roots: CatalogRoot[];
  truncated: boolean;
  grant_id: string;
}

export interface ModelEndpointSpec {
  kind: string;
  base_url: string | null;
  region: string | null;
  deployment_name: string | null;
  api_version: string | null;
  credential_ref: string | null;
}

export interface ModelManifestDetail {
  uri: string;
  provider: string;
  pinned_model_id: string;
  backend: string;
  endpoint: ModelEndpointSpec;
  limits: Record<string, number>;
  pricing_usd_per_1m: Record<string, number>;
  policy: {
    allowed_envs: string[];
    data_classification_max: string | null;
  };
  allowed_envs: string[];
  data_classification_max: string | null;
  pinned_uri: string;
  sha256: string;
}

export interface ModelUsageSummary {
  run_count: number;
  call_count: number;
  cost_usd: number;
  input_tokens: number;
  output_tokens: number;
  cached_tokens: number;
}

export interface ModelShowResponse {
  uri: string;
  pinned: string;
  sha256: string;
  valid: boolean;
  error: string | null;
  model: ModelManifestDetail | null;
  raw_yaml: string;
  commits: CatalogCommit[];
  writable: boolean;
  capabilities: Record<string, boolean>;
  permissions: RegistryPermissionsMatrix;
  runs: {
    exact_uri: RegistryRunRow[];
    pinned_model_id: RegistryRunRow[];
  };
  usage: ModelUsageSummary;
  grant_id: string;
}

export interface AgentManifestSummary {
  uri: string;
  name: string;
  store: string;
  driver: string;
  read_only: boolean;
  valid: boolean;
  error: string | null;
  model: string | null;
  system_prompt: string | null;
  skills_count: number;
  skills: string[];
  tools: string[];
  limits: Record<string, unknown>;
  has_output_schema: boolean;
  sha256: string | null;
}

export interface AgentManifestsListResponse {
  agents: AgentManifestSummary[];
  roots: CatalogRoot[];
  truncated: boolean;
  grant_id: string;
}

export interface AgentManifestDetail {
  uri: string;
  model: string;
  system_prompt: string | null;
  skills: string[];
  tools: string[];
  output_schema: Record<string, unknown> | null;
  limits: Record<string, unknown>;
  pinned_uri: string;
  sha256: string;
}

export interface AgentDependencyNode {
  kind: "model" | "prompt" | "skill";
  status: "pinned" | "unpinned" | "literal" | "missing" | "redacted";
  uri?: string;
  canonical_uri?: string;
  value?: string;
}

export interface AgentManifestShowResponse {
  uri: string;
  pinned: string;
  sha256: string;
  valid: boolean;
  error: string | null;
  agent: AgentManifestDetail | null;
  raw_yaml: string;
  commits: CatalogCommit[];
  dependencies: AgentDependencyNode[];
  runs: RegistryRunRow[];
  writable: boolean;
  capabilities: Record<string, boolean>;
  permissions: RegistryPermissionsMatrix;
  grant_id: string;
}

export interface AgentDiffSide {
  spec_sha256: string;
  first_run: string | null;
  created_at: string | null;
  spec: Record<string, unknown>;
  bodies_redacted: boolean;
  run_count: number;
  recent_runs: string[];
}

export interface AgentDiffField {
  field: string;
  tier: "spec" | "body";
  left: unknown;
  right: unknown;
  changed: boolean | null;
  redacted: boolean;
}

export interface AgentDiffResponse {
  agent: string;
  left: AgentDiffSide;
  right: AgentDiffSide;
  fields: AgentDiffField[];
  bodies_redacted: boolean;
  grant_id: string;
}

export interface ProfileSummaryItem {
  uri: string;
  name: string;
  display_name: string;
  parent_uri: string | null;
  store: string;
  driver: string;
  read_only: boolean;
  lifecycle_status: string | null;
  parent: string | null;
  override_policy: string | null;
  default_level: string | null;
  bound_apps_count: number;
  valid: boolean;
  error: string | null;
}

export interface ProfilesListResponse {
  profiles: ProfileSummaryItem[];
  roots: CatalogRoot[];
  truncated: boolean;
  grant_id: string;
}

export interface ProfileChainNode {
  uri: string;
  pinned_uri: string;
  sha256: string;
  doc: Record<string, unknown>;
}

export interface ProfileResolution {
  resolved: Record<string, unknown>;
  field_origins: Record<string, "inherited" | "overridden" | "added">;
  warnings: string[];
  sha256: string;
  parent_uri: string | null;
}

export interface BoundAppRecord extends ProjectAppRecord {
  latest_pin?: string | null;
  pin_drift?: boolean;
}

export interface ProfileShowResponse {
  uri: string;
  raw_doc: Record<string, unknown>;
  raw_yaml: string;
  chain: ProfileChainNode[];
  resolution: ProfileResolution;
  commits: CatalogCommit[];
  latest_pin: string | null;
  bound_apps: BoundAppRecord[];
  runs: RegistryRunRow[];
  writable: boolean;
  capabilities: Record<string, boolean>;
  permissions: RegistryPermissionsMatrix;
  grant_id: string;
}

export interface ProfilePreviewResponse {
  valid: boolean;
  error: string | null;
  resolved: Record<string, unknown> | null;
  field_origins: Record<string, "inherited" | "overridden" | "added">;
  warnings: string[];
  chain: ProfileChainNode[];
  grant_id: string;
}

export interface BoundProfileSummary {
  uri: string;
  status: "resolved" | "redacted" | "error";
  profile_pin?: string | null;
  latest_pin?: string | null;
  pin_drift?: boolean;
  resolution?: ProfileResolution;
  warnings?: string[];
  chain?: ProfileChainNode[];
  error?: string;
}

export interface ProjectAppShowResponse {
  app: ProjectAppRecord;
  project: ProjectRecord | null;
  profile: BoundProfileSummary | null;
  runs: RegistryRunRow[];
  permissions: {
    app: RegistryPermissionsMatrix;
    project: RegistryPermissionsMatrix;
  };
  grant_id: string;
}

export interface ImageAdmissionCheck {
  hook: string;
  status: string;
  details: string;
}

export interface ImageSourceMeta {
  kind: "registry" | "local_daemon";
  ref: string;
  registry?: string | null;
  mirrors?: string[];
  credential_ref?: string | null;
  transport?: string | null;
}

export interface ImageLineageMeta {
  source_code?: string | null;
  dockerfile?: string | null;
  lockfile_sha256?: string | null;
  base_image?: string | null;
}

export interface ImageAttestationMeta {
  kind: string;
  issuer?: string | null;
  subject?: string | null;
  sbom_uri?: string | null;
}

export interface ImageAdmissionMeta {
  admitted_at?: string | null;
  checks?: ImageAdmissionCheck[];
}

export interface ImageManifestData {
  uri: string;
  pinned_uri: string;
  sha256: string;
  origin: "own" | "ext";
  org: string;
  domain: string;
  env: string;
  name: string;
  kind: string;
  description: string;
  digest: string | null;
  image_id: string | null;
  platforms: string[];
  user: string;
  wire_protocol: string | null;
  source: ImageSourceMeta;
  lineage: ImageLineageMeta;
  attestation: ImageAttestationMeta;
  admission: ImageAdmissionMeta;
}

export interface ImageSummary extends Partial<ImageManifestData> {
  uri: string;
  origin: "own" | "ext";
  org: string;
  domain: string;
  env: string;
  name: string;
  valid: boolean;
  error: string | null;
  store?: string;
  driver?: string;
  read_only?: boolean;
  stages: Record<string, string>;
  run_count: number;
  exact_run_count?: number;
  digest_run_count?: number;
}

export interface ImagesListResponse {
  images: ImageSummary[];
  count: number;
  grant_id: string;
}

export interface ImageDetailResponse {
  uri: string;
  pinned: string;
  sha256: string;
  origin: "own" | "ext";
  env: string;
  valid: boolean;
  error: string | null;
  image: ImageManifestData;
  raw_yaml: string;
  commits: CatalogCommit[];
  stages: Record<string, string>;
  lineage: ImageLineageMeta;
  admission: ImageAdmissionMeta;
  writable: boolean;
  capabilities: Record<string, boolean>;
  permissions: RegistryPermissionsMatrix;
  runs: {
    exact_uri: RegistryRunRow[];
    image_digest: RegistryRunRow[];
  };
  grant_id: string;
}

// Stage 2C: ui_doc AST, HITL waits, steering, and resume contracts

export type UiDocInlineToken =
  | { type: "text"; text: string }
  | { type: "code"; code: string }
  | { type: "link"; text: string; href: string }
  | { type: "strong"; children: UiDocInlineToken[] }
  | { type: "em"; children: UiDocInlineToken[] };

export type UiDocAstNode =
  | { type: "heading"; level: number; children: UiDocInlineToken[] }
  | { type: "paragraph"; children: UiDocInlineToken[] }
  | { type: "list"; ordered: boolean; items: UiDocInlineToken[][] }
  | { type: "markdown_table"; headers: UiDocInlineToken[][]; rows: UiDocInlineToken[][][] }
  | { type: "callout"; kind: "info" | "warning" | "danger" | string; title?: string; children: UiDocAstNode[] }
  | { type: "table"; from: string; from_path?: string[]; columns?: string[]; max_rows?: number; caption?: string }
  | { type: "artifact" | "diff"; ref: string; scheme?: string; label?: string }
  | {
      type: "field";
      name: string;
      label?: string;
      help?: string;
      placeholder?: string;
      multiline?: boolean;
      readonly?: boolean;
      generated?: boolean;
    }
  | {
      type: "choice";
      name: string;
      mode: "single" | "multi";
      label?: string;
      help?: string;
      options?: unknown[];
      generated?: boolean;
    }
  | {
      type: "confirm";
      name: string;
      label?: string;
      help?: string;
      approve_label?: string;
      reject_label?: string;
      generated?: boolean;
    };

export interface UiDocAst {
  version: number;
  nodes: UiDocAstNode[];
  bound_fields?: string[];
  fallback_fields?: string[];
  artifact_refs?: string[];
}

export interface WaitRecord {
  wait_id: string;
  execution_id: string;
  attempt_id?: string | null;
  fencing_epoch?: number | null;
  run_id?: string | null;
  step_seq?: number | null;
  wait_key?: string | null;
  kind: string;
  status: string;
  decision?: string | null;
  grant_id?: string | null;
  required_roles: string[];
  quorum_policy?: string | null;
  forbid_self_approval: boolean;
  deadline_at?: string | null;
  created_at?: string | null;
  resolved_at?: string | null;
  session_id?: string | null;
  app_uri?: string | null;
  project_uri?: string | null;
  surface?: string | null;
  response_schema_sha256?: string | null;
  response_sha256?: string | null;
  bodies_redacted: boolean;
  prompt_text?: string | null;
  response_schema?: Record<string, unknown> | null;
  context?: Record<string, unknown> | null;
  ui_doc?: string | null;
  ui_doc_ast?: UiDocAst | null;
  response?: unknown;
  requested_by_principal_id?: string | null;
  requested_by_actor?: string | null;
  resolved_by_principal_id?: string | null;
  resolved_by_actor?: string | null;
}

export interface WaitsListResponse {
  waits: WaitRecord[];
  grant_id: string;
}

export interface WaitDetailResponse {
  wait: WaitRecord;
  execution: ExecutionRecord | null;
  grant_id: string;
}

export interface WaitResolveResponse {
  resolved: boolean;
  wait: WaitRecord;
  event_seq?: number | null;
  resumed: boolean;
  resume_error?: string | null;
  execution?: ExecutionRecord | null;
  grant_id?: string;
}

export interface WaitConflictDetail {
  wait_id?: string;
  status: string;
  decision?: string | null;
  resolved_at?: string | null;
  resolved_by_actor?: string | null;
  message: string;
}

export interface WaitSseEvent {
  seq: number | null;
  event_type: string;
  wait_id?: string;
  execution_id?: string;
  created_at?: string;
  payload: Record<string, unknown>;
  raw: Record<string, unknown>;
}

export interface SteerRecord {
  steer_id: string;
  execution_id: string;
  seq: number;
  created_at?: string | null;
  consumed_at?: string | null;
  consumed_attempt_id?: string | null;
  bodies_redacted: boolean;
  body_text?: string | null;
  author_principal_id?: string | null;
  author_actor?: string | null;
}

export interface SteerListResponse {
  execution_id: string;
  messages: SteerRecord[];
  count?: number;
  grant_id: string;
}

export interface SteerPostResponse {
  steer: SteerRecord;
  idempotent_replay: boolean;
  grant_id: string;
}

export interface ExecutionResumeResponse {
  execution_id?: string;
  status?: string;
  execution?: ExecutionRecord;
  grant_id: string;
}
