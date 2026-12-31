import type {
  AgentDetailResponse,
  AgentDiffResponse,
  AgentManifestDetail,
  AgentManifestShowResponse,
  AgentManifestsListResponse,
  AgentsListResponse,
  AppRunsResponse,
  CatalogCatResponse,
  CatalogConfigResponse,
  CatalogItemsResponse,
  CatalogLsResponse,
  CatalogPermissionsResponse,
  CatalogResolveResponse,
  CatalogStatResponse,
  CreateRunPayload,
  CreateRunResponse,
  DashboardSummary,
  DeleteElementResponse,
  EvalAssessment,
  EvalAssessmentsResponse,
  EvalConfigResponse,
  EvalEloRow,
  EvalFilters,
  EvalJudgeTraceResponse,
  EvalLeaderboardResponse,
  EvalPairwiseResponse,
  EvalPairwiseVote,
  EvalRunsResponse,
  EvalRunTraceResponse,
  EvidenceMlflowResponse,
  EvidenceOutputPreviewResponse,
  EvidencePayloadResponse,
  EvidenceReplayResponse,
  EvidenceVerifyResponse,
  EvidenceWorkspaceResponse,
  ExperimentCompareResponse,
  ExperimentDetailResponse,
  ExperimentDiffResponse,
  ExperimentsListResponse,
  ExecutionDetailResponse,
  ExecutionRecord,
  ExecutionResumeResponse,
  ExecutionsListResponse,
  ImageDetailResponse,
  ImagesListResponse,
  JudgeProgressionResponse,
  LineageResponse,
  LintResultResponse,
  LiveFeedItem,
  ModelManifestDetail,
  ModelShowResponse,
  ModelsListResponse,
  ProfilePreviewResponse,
  ProfileShowResponse,
  ProfilesListResponse,
  ProjectAppRecord,
  ProjectAppShowResponse,
  ProjectAppsListResponse,
  ProjectRecord,
  ProjectShowResponse,
  ProjectsListResponse,
  ReconcileExecutionsResponse,
  RegisterTourProjectsResponse,
  RerunSpecResponse,
  Role,
  RunDetailResponse,
  RunTourResponse,
  RunsListResponse,
  SavedFilterRecord,
  SavedFiltersResponse,
  ScopedAssetReadResponse,
  ScopedAssetSaveResponse,
  SessionResponse,
  SteerListResponse,
  SteerPostResponse,
  SystemHealth,
  WaitDetailResponse,
  WaitResolveResponse,
  WaitSseEvent,
  WaitsListResponse,
} from "./types";

export class ApiError extends Error {
  readonly status: number;
  readonly detail?: unknown;

  constructor(status: number, message: string, detail?: unknown) {
    super(message);
    this.status = status;
    this.detail = detail;
  }
}

export function formatErrorDetail(rawDetail: unknown, fallback: string): string {
  if (typeof rawDetail === "string" && rawDetail.trim()) {
    return rawDetail;
  }
  if (Array.isArray(rawDetail) && rawDetail.length > 0) {
    const msgs = rawDetail
      .map((item) => {
        if (typeof item === "string") return item;
        if (item && typeof item === "object") {
          const rec = item as Record<string, unknown>;
          const loc = Array.isArray(rec.loc) ? rec.loc.join(".") : "";
          const msg = typeof rec.msg === "string" ? rec.msg : typeof rec.message === "string" ? rec.message : "";
          if (loc && msg) return `${loc}: ${msg}`;
          if (msg) return msg;
        }
        try {
          return JSON.stringify(item);
        } catch {
          return "";
        }
      })
      .filter(Boolean);
    if (msgs.length > 0) return msgs.join("; ");
  }
  if (rawDetail && typeof rawDetail === "object" && !Array.isArray(rawDetail)) {
    const rec = rawDetail as Record<string, unknown>;
    if (typeof rec.message === "string" && rec.message.trim()) {
      return rec.message;
    }
    try {
      return JSON.stringify(rawDetail);
    } catch {
      return fallback;
    }
  }
  return fallback;
}

async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    credentials: "include",
    ...init,
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {}),
    },
  });
  if (!res.ok) {
    const fallback = res.statusText || `HTTP ${res.status}`;
    let message = fallback;
    let rawDetail: unknown;
    try {
      const body = (await res.json()) as { detail?: unknown };
      if (body && "detail" in body && body.detail !== undefined) {
        rawDetail = body.detail;
        message = formatErrorDetail(body.detail, fallback);
      }
    } catch {
      // Keep HTTP status detail when response body is not JSON.
    }
    throw new ApiError(res.status, message, rawDetail);
  }
  return (await res.json()) as T;
}

export function fetchMe(): Promise<SessionResponse> {
  return requestJson<SessionResponse>("/auth/me");
}

export function login(username: string, password: string): Promise<SessionResponse> {
  return requestJson<SessionResponse>("/auth/login", {
    method: "POST",
    body: JSON.stringify({ username, password }),
  });
}

export function logout(): Promise<{ ok: boolean }> {
  return requestJson<{ ok: boolean }>("/auth/logout", { method: "POST" });
}

export function fetchSystemHealth(): Promise<SystemHealth> {
  return requestJson<SystemHealth>("/api/v1/system/health");
}

export function fetchDashboard(role: Role): Promise<DashboardSummary> {
  return requestJson<DashboardSummary>(`/api/v1/dashboard/${encodeURIComponent(role)}`);
}

export function fetchCatalogConfig(tenant?: string): Promise<CatalogConfigResponse> {
  const qs = tenant ? `?tenant=${encodeURIComponent(tenant)}` : "";
  return requestJson<CatalogConfigResponse>(`/api/v1/catalog/config${qs}`);
}

export function fetchCatalogItems(scheme?: string, tenant?: string): Promise<CatalogItemsResponse> {
  const params = new URLSearchParams();
  if (scheme) params.set("scheme", scheme);
  if (tenant) params.set("tenant", tenant);
  const qs = params.toString() ? `?${params.toString()}` : "";
  return requestJson<CatalogItemsResponse>(`/api/v1/catalog/items${qs}`);
}

export function resolveCatalogUri(uri: string, pin = true): Promise<CatalogResolveResponse> {
  const params = new URLSearchParams({ uri, pin: pin ? "true" : "false" });
  return requestJson<CatalogResolveResponse>(`/api/v1/catalog/resolve?${params.toString()}`);
}

export function listCatalogUri(uri: string): Promise<CatalogLsResponse> {
  const params = new URLSearchParams({ uri });
  return requestJson<CatalogLsResponse>(`/api/v1/catalog/ls?${params.toString()}`);
}

export function statCatalogUri(uri: string): Promise<CatalogStatResponse> {
  const params = new URLSearchParams({ uri, include_log: "true" });
  return requestJson<CatalogStatResponse>(`/api/v1/catalog/stat?${params.toString()}`);
}

export function catCatalogUri(uri: string, maxBytes = 65536): Promise<CatalogCatResponse> {
  const params = new URLSearchParams({ uri, max_bytes: String(maxBytes) });
  return requestJson<CatalogCatResponse>(`/api/v1/catalog/cat?${params.toString()}`);
}

export function fetchCatalogPermissions(
  uri: string,
  kind: "uri" | "store" | "scheme" | "entry" | "stage" = "uri",
): Promise<CatalogPermissionsResponse> {
  const params = new URLSearchParams({ uri, kind });
  return requestJson<CatalogPermissionsResponse>(`/api/v1/catalog/permissions?${params.toString()}`);
}

export function createCatalogElement(payload: Record<string, unknown>): Promise<Record<string, unknown>> {
  const uri =
    typeof payload.uri === "string" ? payload.uri : typeof payload.prefix === "string" ? payload.prefix : "config";
  const params = new URLSearchParams({ uri });
  return requestJson<Record<string, unknown>>(`/api/v1/catalog/elements?${params.toString()}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteCatalogElement(args: {
  kind: "entry" | "stage" | "scheme" | "store" | "object";
  uri: string;
  stage?: string;
  tenant?: string | null;
  dryRun?: boolean;
}): Promise<DeleteElementResponse> {
  const params = new URLSearchParams({
    kind: args.kind,
    uri: args.uri,
    dry_run: args.dryRun ? "true" : "false",
  });
  if (args.stage) params.set("stage", args.stage);
  if (args.tenant) params.set("tenant", args.tenant);
  return requestJson<DeleteElementResponse>(`/api/v1/catalog/elements?${params.toString()}`, {
    method: "DELETE",
  });
}

export function commitCatalogUri(payload: {
  uri: string;
  message: string;
  metadata?: Record<string, string>;
}): Promise<{ uri: string; pinned: string; grant_id: string }> {
  const params = new URLSearchParams({ uri: payload.uri });
  return requestJson(`/api/v1/catalog/commit?${params.toString()}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function branchCatalogUri(payload: {
  uri: string;
  source: string;
}): Promise<{ uri: string; physical: string; grant_id: string }> {
  const params = new URLSearchParams({ uri: payload.uri });
  return requestJson(`/api/v1/catalog/branch?${params.toString()}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function mergeCatalogUri(payload: {
  uri: string;
  source: string;
  message?: string;
  strategy?: string | null;
}): Promise<{ uri: string; pinned: string; grant_id: string }> {
  const params = new URLSearchParams({ uri: payload.uri });
  return requestJson(`/api/v1/catalog/merge?${params.toString()}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchExperiments(filters?: { project?: string; type?: string }): Promise<ExperimentsListResponse> {
  const params = new URLSearchParams();
  if (filters?.project) params.set("project", filters.project);
  if (filters?.type) params.set("type", filters.type);
  const qs = params.toString() ? `?${params.toString()}` : "";
  return requestJson<ExperimentsListResponse>(`/api/v1/experiments${qs}`);
}

export function showExperiment(uri: string): Promise<ExperimentDetailResponse> {
  const params = new URLSearchParams({ uri });
  return requestJson<ExperimentDetailResponse>(`/api/v1/experiments/show?${params.toString()}`);
}

export function compareExperiments(uris: string[]): Promise<ExperimentCompareResponse> {
  const params = new URLSearchParams();
  for (const u of uris) params.append("uris", u);
  return requestJson<ExperimentCompareResponse>(`/api/v1/experiments/compare?${params.toString()}`);
}

export function fetchRuns(filters?: {
  project?: string;
  app?: string;
  experiment?: string;
  agent?: string;
  session_id?: string;
  surface?: string;
  status?: string;
  include_internal?: boolean;
  limit?: number;
}): Promise<RunsListResponse> {
  const params = new URLSearchParams();
  if (filters?.project) params.set("project", filters.project);
  if (filters?.app) params.set("app", filters.app);
  if (filters?.experiment) params.set("experiment", filters.experiment);
  if (filters?.agent) params.set("agent", filters.agent);
  if (filters?.session_id) params.set("session_id", filters.session_id);
  if (filters?.surface) params.set("surface", filters.surface);
  if (filters?.status) params.set("status", filters.status);
  if (filters?.include_internal !== undefined) params.set("include_internal", String(filters.include_internal));
  if (filters?.limit) params.set("limit", String(filters.limit));
  const qs = params.toString() ? `?${params.toString()}` : "";
  return requestJson<RunsListResponse>(`/api/v1/runs${qs}`);
}

export function showRun(runId: string): Promise<RunDetailResponse> {
  return requestJson<RunDetailResponse>(`/api/v1/runs/${encodeURIComponent(runId)}`);
}

export function fetchEvidenceLineage(uri: string): Promise<LineageResponse> {
  const params = new URLSearchParams({ uri });
  return requestJson<LineageResponse>(`/api/v1/evidence/lineage?${params.toString()}`);
}

export function fetchExecutions(filters?: {
  status?: string;
  kind?: string;
  limit?: number;
}): Promise<ExecutionsListResponse> {
  const params = new URLSearchParams();
  if (filters?.status) params.set("status", filters.status);
  if (filters?.kind) params.set("kind", filters.kind);
  if (filters?.limit) params.set("limit", String(filters.limit));
  const qs = params.toString() ? `?${params.toString()}` : "";
  return requestJson<ExecutionsListResponse>(`/api/v1/executions${qs}`);
}

export function showExecution(executionId: string, tailLines = 200): Promise<ExecutionDetailResponse> {
  return requestJson<ExecutionDetailResponse>(
    `/api/v1/executions/${encodeURIComponent(executionId)}?tail_lines=${tailLines}`,
  );
}

export function cancelExecution(
  executionId: string,
): Promise<{ cancelled: boolean; execution: ExecutionRecord; grant_id: string }> {
  return requestJson(`/api/v1/executions/${encodeURIComponent(executionId)}`, { method: "DELETE" });
}

export function reconcileExecutions(): Promise<ReconcileExecutionsResponse> {
  return requestJson<ReconcileExecutionsResponse>("/api/v1/executions/reconcile", { method: "POST" });
}

export function createRun(payload: CreateRunPayload): Promise<CreateRunResponse> {
  return requestJson<CreateRunResponse>("/api/v1/runs", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function cancelRun(
  runId: string,
): Promise<{ cancelled: boolean; run_id: string; execution: ExecutionRecord; grant_id: string }> {
  return requestJson(`/api/v1/runs/${encodeURIComponent(runId)}`, { method: "DELETE" });
}

export function fetchRerunSpec(runId: string): Promise<RerunSpecResponse> {
  return requestJson<RerunSpecResponse>(`/api/v1/runs/${encodeURIComponent(runId)}/rerun-spec`);
}

export function authorExperiment(payload: {
  uri: string;
  kind: string;
  description: string;
  inputs: string[];
  metrics: string[];
  project?: string | null;
  app?: string | null;
  type?: string | null;
  message?: string;
}): Promise<{ uri: string; pin: string; sha256: string; experiment: Record<string, unknown>; grant_id: string }> {
  return requestJson("/api/v1/experiments", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function diffExperimentVersions(leftPin: string, rightPin: string): Promise<ExperimentDiffResponse> {
  const params = new URLSearchParams({ left_pin: leftPin, right_pin: rightPin });
  return requestJson<ExperimentDiffResponse>(`/api/v1/experiments/diff?${params.toString()}`);
}

export function fetchAgents(): Promise<AgentsListResponse> {
  return requestJson<AgentsListResponse>("/api/v1/agents");
}

export function showAgent(name: string): Promise<AgentDetailResponse> {
  const encoded = name.split("/").map(encodeURIComponent).join("/");
  return requestJson<AgentDetailResponse>(`/api/v1/agents/${encoded}`);
}

export function runTour(tourId: string, online = false, projectUri?: string): Promise<RunTourResponse> {
  return requestJson<RunTourResponse>(`/api/v1/tours/${encodeURIComponent(tourId)}/run`, {
    method: "POST",
    body: JSON.stringify({ online, ...(projectUri ? { project_uri: projectUri } : {}) }),
  });
}

export function fetchEvidenceWorkspace(runId: string): Promise<EvidenceWorkspaceResponse> {
  return requestJson<EvidenceWorkspaceResponse>(`/api/v1/evidence/runs/${encodeURIComponent(runId)}`);
}

export function fetchEvidencePayload(runId: string, sha256: string): Promise<EvidencePayloadResponse> {
  return requestJson<EvidencePayloadResponse>(
    `/api/v1/evidence/runs/${encodeURIComponent(runId)}/payloads/${encodeURIComponent(sha256)}`,
  );
}

export function fetchEvidenceOutputPreview(runId: string, relPath: string): Promise<EvidenceOutputPreviewResponse> {
  const encodedPath = relPath.split("/").map(encodeURIComponent).join("/");
  return requestJson<EvidenceOutputPreviewResponse>(
    `/api/v1/evidence/runs/${encodeURIComponent(runId)}/outputs/${encodedPath}`,
  );
}

export function evidenceOutputDownloadUrl(runId: string, relPath: string): string {
  const encodedPath = relPath.split("/").map(encodeURIComponent).join("/");
  return `/api/v1/evidence/runs/${encodeURIComponent(runId)}/outputs/${encodedPath}?download=true`;
}

export function verifyRunEvidence(
  runId: string,
  payload?: { bundle?: string | null; require_bundle?: boolean },
): Promise<EvidenceVerifyResponse> {
  return requestJson<EvidenceVerifyResponse>(`/api/v1/evidence/runs/${encodeURIComponent(runId)}/verify`, {
    method: "POST",
    body: JSON.stringify(payload ?? {}),
  });
}

export function exportRunToMlflow(runId: string, level?: string): Promise<EvidenceMlflowResponse> {
  return requestJson<EvidenceMlflowResponse>(`/api/v1/evidence/runs/${encodeURIComponent(runId)}/mlflow`, {
    method: "POST",
    body: JSON.stringify(level ? { level } : {}),
  });
}

export function fetchEvidenceReplay(
  runId: string,
  level: "names" | "usage" | "bodies",
  limit = 500,
): Promise<EvidenceReplayResponse> {
  const params = new URLSearchParams({ level, limit: String(limit) });
  return requestJson<EvidenceReplayResponse>(
    `/api/v1/evidence/runs/${encodeURIComponent(runId)}/replay?${params.toString()}`,
  );
}

export function fetchEvalLeaderboard(filters?: {
  experiment?: string;
  org?: string;
  group_by?: "agent" | "model";
}): Promise<EvalLeaderboardResponse> {
  const params = new URLSearchParams();
  if (filters?.experiment) params.set("experiment", filters.experiment);
  if (filters?.org) params.set("org", filters.org);
  if (filters?.group_by) params.set("group_by", filters.group_by);
  const qs = params.toString();
  return requestJson<EvalLeaderboardResponse>(qs ? `/api/v1/evals/leaderboard?${qs}` : "/api/v1/evals/leaderboard");
}

export function fetchEvalAssessments(filters?: {
  experiment?: string;
  include_runs?: boolean;
}): Promise<EvalAssessmentsResponse> {
  const params = new URLSearchParams();
  if (filters?.experiment) params.set("experiment", filters.experiment);
  if (filters?.include_runs) params.set("include_runs", "true");
  const qs = params.toString();
  return requestJson<EvalAssessmentsResponse>(qs ? `/api/v1/evals/assessments?${qs}` : "/api/v1/evals/assessments");
}

export function createEvalAssessment(payload: {
  target_kind?: "run" | "span";
  target_id: string;
  name: string;
  value: unknown;
  rationale?: string;
  source?: "human" | "judge" | "code" | "imported";
  metadata?: Record<string, unknown>;
}): Promise<{ assessment: EvalAssessment; grant_id: string }> {
  return requestJson<{ assessment: EvalAssessment; grant_id: string }>("/api/v1/evals/assessments", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteEvalAssessment(assessmentId: string): Promise<{ deleted: boolean; id: string; grant_id: string }> {
  return requestJson<{ deleted: boolean; id: string; grant_id: string }>(
    `/api/v1/evals/assessments/${encodeURIComponent(assessmentId)}`,
    { method: "DELETE" },
  );
}

export function fetchEvalPairwise(filters?: {
  experiment?: string;
  group_by?: "agent" | "model" | "run";
}): Promise<EvalPairwiseResponse> {
  const params = new URLSearchParams({ include_next: "true" });
  if (filters?.experiment) params.set("experiment", filters.experiment);
  if (filters?.group_by) params.set("group_by", filters.group_by);
  return requestJson<EvalPairwiseResponse>(`/api/v1/evals/pairwise?${params.toString()}`);
}

export function createEvalPairwise(payload: {
  run_a: string;
  run_b: string;
  winner: "a" | "b" | "tie" | "both_bad";
  experiment?: string | null;
  question_key?: string | null;
  rationale?: string;
}): Promise<{ vote: EvalPairwiseVote; elo: EvalEloRow[]; grant_id: string }> {
  return requestJson<{ vote: EvalPairwiseVote; elo: EvalEloRow[]; grant_id: string }>("/api/v1/evals/pairwise", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function enqueueEvalSweep(payload: {
  sweep_yaml?: string;
  sweep?: Record<string, unknown>;
  mode?: string;
  bundle_scheme?: string;
  skip_existing?: boolean;
  profile_pin?: string;
  surface?: string;
  external_facing?: boolean;
  runtime?: string;
  session_id?: string;
}): Promise<{ execution: ExecutionRecord; grant_id: string }> {
  return requestJson<{ execution: ExecutionRecord; grant_id: string }>("/api/v1/evals/sweeps", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function enqueueEvalJudge(payload: {
  experiment?: string;
  run_ids?: string[];
  metric_name: string;
  rubric?: string;
  mode: "contains" | "regex" | "llm" | "reference" | "agentic" | "elo";
  contains?: string;
  regex?: string;
  model?: string;
  backend?: string;
  mock_response?: string;
  reference_uri?: string;
  reference_text?: string;
  tools?: string[];
  stage_candidate_bundle?: boolean;
  profile_pin?: string;
  app?: string;
  project?: string;
  bundle_scheme?: string;
  evidence_mode?: string;
  surface?: string;
  external_facing?: boolean;
  runtime?: string;
  session_id?: string;
}): Promise<{ execution: ExecutionRecord; grant_id: string }> {
  return requestJson<{ execution: ExecutionRecord; grant_id: string }>("/api/v1/evals/judges", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function enqueueEvalMlflowBatch(payload: {
  experiment?: string;
  run_ids?: string[];
  level?: "names" | "usage" | "bodies";
}): Promise<{ execution: ExecutionRecord; grant_id: string }> {
  return requestJson<{ execution: ExecutionRecord; grant_id: string }>("/api/v1/evals/mlflow-batch", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchEvalRuns(filters?: EvalFilters & { experiment?: string; include_dag?: boolean }): Promise<EvalRunsResponse> {
  const params = new URLSearchParams();
  if (filters?.experiment) params.set("experiment", filters.experiment);
  if (filters?.question) params.set("question", filters.question);
  if (filters?.model) params.set("model", filters.model);
  if (filters?.setup) params.set("setup", filters.setup);
  if (filters?.input) params.set("input", filters.input);
  if (filters?.status) params.set("status", filters.status);
  if (filters?.judge) params.set("judge", filters.judge);
  if (filters?.verdict) params.set("verdict", filters.verdict);
  if (filters?.disagree) params.set("disagree", filters.disagree);
  if (filters?.elo_status) params.set("elo_status", filters.elo_status);
  if (filters?.include_dag) params.set("include_dag", "true");
  const qs = params.toString();
  return requestJson<EvalRunsResponse>(qs ? `/api/v1/evals/runs?${qs}` : "/api/v1/evals/runs");
}

export function fetchEvalRunTrace(runId: string, messages = false): Promise<EvalRunTraceResponse> {
  const qs = messages ? "?messages=true" : "";
  return requestJson<EvalRunTraceResponse>(`/api/v1/evals/runs/${encodeURIComponent(runId)}/trace${qs}`);
}

export function fetchEvalRunJudgeTrace(runId: string, messages = false): Promise<EvalJudgeTraceResponse> {
  const qs = messages ? "?messages=true" : "";
  return requestJson<EvalJudgeTraceResponse>(`/api/v1/evals/runs/${encodeURIComponent(runId)}/judge-trace${qs}`);
}

export function lintEvalSweep(payload: { sweep_yaml?: string; sweep?: Record<string, unknown> }): Promise<LintResultResponse> {
  return requestJson<LintResultResponse>("/api/v1/evals/lint", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchProjects(prefix?: string): Promise<ProjectsListResponse> {
  const qs = prefix ? `?prefix=${encodeURIComponent(prefix)}` : "";
  return requestJson<ProjectsListResponse>(`/api/v1/projects${qs}`);
}

export function showProject(uri: string): Promise<ProjectShowResponse> {
  return requestJson<ProjectShowResponse>(`/api/v1/projects/show?uri=${encodeURIComponent(uri)}`);
}

export function upsertProject(payload: {
  uri: string;
  kind: string;
  description: string;
  owner?: string;
  default_experiment?: string | null;
  canary_experiments?: string[];
  experiments?: string[];
  agents?: string[];
  entrypoint?: string;
  supports_online?: boolean;
  tenant?: string | null;
}): Promise<{ project: ProjectRecord; grant_id: string }> {
  return requestJson<{ project: ProjectRecord; grant_id: string }>("/api/v1/projects", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteProject(uri: string): Promise<{ deleted: string; grant_id: string }> {
  return requestJson<{ deleted: string; grant_id: string }>(`/api/v1/projects?uri=${encodeURIComponent(uri)}`, {
    method: "DELETE",
  });
}

export function registerTourProjects(payload?: {
  org?: string;
  domain?: string;
  env?: string;
  tour_ids?: string[];
}): Promise<RegisterTourProjectsResponse> {
  return requestJson<RegisterTourProjectsResponse>("/api/v1/projects/tours", {
    method: "POST",
    body: JSON.stringify(payload ?? {}),
  });
}

export function fetchProjectRuns(uri: string): Promise<AppRunsResponse> {
  return requestJson<AppRunsResponse>(`/api/v1/projects/runs?uri=${encodeURIComponent(uri)}`);
}

export function fetchProjectApps(projectUri?: string, status?: string): Promise<ProjectAppsListResponse> {
  const params = new URLSearchParams();
  if (projectUri) params.set("project_uri", projectUri);
  if (status) params.set("status", status);
  const qs = params.toString();
  return requestJson<ProjectAppsListResponse>(qs ? `/api/v1/projects/apps?${qs}` : "/api/v1/projects/apps");
}

export function showProjectApp(uri: string): Promise<ProjectAppShowResponse> {
  return requestJson<ProjectAppShowResponse>(`/api/v1/projects/apps/show?uri=${encodeURIComponent(uri)}`);
}

export function fetchModels(filters?: {
  provider?: string;
  env?: string;
  q?: string;
}): Promise<ModelsListResponse> {
  const params = new URLSearchParams();
  if (filters?.provider) params.set("provider", filters.provider);
  if (filters?.env) params.set("env", filters.env);
  if (filters?.q) params.set("q", filters.q);
  const qs = params.toString();
  return requestJson<ModelsListResponse>(qs ? `/api/v1/models?${qs}` : "/api/v1/models");
}

export function showModel(uri: string): Promise<ModelShowResponse> {
  return requestJson<ModelShowResponse>(`/api/v1/models/show?uri=${encodeURIComponent(uri)}`);
}

export function saveModel(payload: {
  uri: string;
  spec?: Record<string, unknown>;
  yaml?: string;
  message?: string;
}): Promise<{ uri: string; pinned: string; sha256: string; model: ModelManifestDetail; grant_id: string }> {
  return requestJson<{ uri: string; pinned: string; sha256: string; model: ModelManifestDetail; grant_id: string }>(
    "/api/v1/models",
    { method: "POST", body: JSON.stringify(payload) },
  );
}

export function fetchAgentManifests(q?: string): Promise<AgentManifestsListResponse> {
  const qs = q ? `?q=${encodeURIComponent(q)}` : "";
  return requestJson<AgentManifestsListResponse>(`/api/v1/agents/manifests${qs}`);
}

export function showAgentManifest(uri: string): Promise<AgentManifestShowResponse> {
  return requestJson<AgentManifestShowResponse>(`/api/v1/agents/manifests/show?uri=${encodeURIComponent(uri)}`);
}

export function saveAgentManifest(payload: {
  uri: string;
  spec?: Record<string, unknown>;
  yaml?: string;
  message?: string;
}): Promise<{
  uri: string;
  pinned: string;
  sha256: string;
  agent: AgentManifestDetail;
  warnings: string[];
  grant_id: string;
}> {
  return requestJson<{
    uri: string;
    pinned: string;
    sha256: string;
    agent: AgentManifestDetail;
    warnings: string[];
    grant_id: string;
  }>("/api/v1/agents/manifests", { method: "POST", body: JSON.stringify(payload) });
}

export function diffAgentVersions(name: string, leftSha: string, rightSha: string): Promise<AgentDiffResponse> {
  const params = new URLSearchParams({ name, left_sha: leftSha, right_sha: rightSha });
  return requestJson<AgentDiffResponse>(`/api/v1/agents/diff?${params.toString()}`);
}

export function fetchProfiles(filters?: {
  status?: string;
  level?: string;
  q?: string;
}): Promise<ProfilesListResponse> {
  const params = new URLSearchParams();
  if (filters?.status) params.set("status", filters.status);
  if (filters?.level) params.set("level", filters.level);
  if (filters?.q) params.set("q", filters.q);
  const qs = params.toString();
  return requestJson<ProfilesListResponse>(qs ? `/api/v1/profiles?${qs}` : "/api/v1/profiles");
}

export function showProfile(uri: string): Promise<ProfileShowResponse> {
  return requestJson<ProfileShowResponse>(`/api/v1/profiles/show?uri=${encodeURIComponent(uri)}`);
}

export function previewProfile(payload: {
  uri: string;
  spec?: Record<string, unknown>;
  yaml?: string;
}): Promise<ProfilePreviewResponse> {
  return requestJson<ProfilePreviewResponse>("/api/v1/profiles/preview", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function saveProfile(payload: {
  uri: string;
  spec?: Record<string, unknown>;
  yaml?: string;
  message?: string;
}): Promise<{ uri: string; pinned: string; sha256: string; grant_id: string }> {
  return requestJson<{ uri: string; pinned: string; sha256: string; grant_id: string }>("/api/v1/profiles", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchImages(filters?: {
  origin?: string;
  env?: string;
  kind?: string;
  source_kind?: string;
  q?: string;
}): Promise<ImagesListResponse> {
  const params = new URLSearchParams();
  if (filters?.origin) params.set("origin", filters.origin);
  if (filters?.env) params.set("env", filters.env);
  if (filters?.kind) params.set("kind", filters.kind);
  if (filters?.source_kind) params.set("source_kind", filters.source_kind);
  if (filters?.q) params.set("q", filters.q);
  const qs = params.toString();
  return requestJson<ImagesListResponse>(qs ? `/api/v1/images?${qs}` : "/api/v1/images");
}

export function fetchImageDetail(uri: string): Promise<ImageDetailResponse> {
  return requestJson<ImageDetailResponse>(`/api/v1/images/detail?uri=${encodeURIComponent(uri)}`);
}

export function registerImage(payload: {
  uri?: string;
  from_registry?: string;
  from_local?: string;
  import_external?: boolean;
  org?: string;
  domain?: string;
  env?: string;
  kind?: string;
  user?: string;
  description?: string;
  attestation?: string;
  message?: string;
}): Promise<{
  uri: string;
  pinned: string;
  sha256: string;
  digest: string | null;
  image_id: string | null;
  grant_id: string;
}> {
  return requestJson("/api/v1/images/register", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function refreshImage(payload: {
  uri: string;
  mode?: string;
  message?: string;
}): Promise<{
  uri: string;
  pinned: string;
  sha256: string;
  changed: boolean;
  digest: string | null;
  image_id: string | null;
  grant_id: string;
}> {
  return requestJson("/api/v1/images/refresh", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function upsertProjectApp(payload: {
  app_uri: string;
  project_uri: string;
  name: string;
  description?: string;
  owner?: string;
  default_experiment?: string | null;
  canary_experiments?: string[];
  experiments?: string[];
  profile_uri?: string | null;
  profile_pin?: string | null;
  surfaces?: string[];
  entrypoints?: string[];
  status?: string;
  input_schema?: Record<string, unknown> | null;
  ui_doc?: string | null;
}): Promise<{ app: ProjectAppRecord; grant_id: string }> {
  return requestJson<{ app: ProjectAppRecord; grant_id: string }>("/api/v1/projects/apps", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function deleteProjectApp(uri: string): Promise<{ deleted: string; grant_id: string }> {
  return requestJson<{ deleted: string; grant_id: string }>(`/api/v1/projects/apps?uri=${encodeURIComponent(uri)}`, {
    method: "DELETE",
  });
}

export function fetchEvalConfig(experiment: string): Promise<EvalConfigResponse> {
  return requestJson<EvalConfigResponse>(`/api/v1/evals/config?experiment=${encodeURIComponent(experiment)}`);
}

export function saveEvalConfig(payload: {
  experiment: string;
  experiment_yaml?: string;
  sweep_yaml?: string;
  message?: string;
}): Promise<{ experiment: string; pinned: string; lint: LintResultResponse | null; grant_id: string }> {
  return requestJson<{ experiment: string; pinned: string; lint: LintResultResponse | null; grant_id: string }>(
    "/api/v1/evals/config",
    { method: "PUT", body: JSON.stringify(payload) },
  );
}

export function fetchScopedAsset(uri: string): Promise<ScopedAssetReadResponse> {
  return requestJson<ScopedAssetReadResponse>(`/api/v1/evals/assets?uri=${encodeURIComponent(uri)}`);
}

export function saveScopedAsset(payload: {
  uri: string;
  content: string;
  message?: string;
}): Promise<ScopedAssetSaveResponse> {
  return requestJson<ScopedAssetSaveResponse>("/api/v1/evals/assets", {
    method: "PUT",
    body: JSON.stringify(payload),
  });
}

export function saveAnswerFromRun(payload: {
  run_id: string;
  uri: string;
  message?: string;
}): Promise<{ run_id: string; uri: string; pinned: string; size: number; sha256: string; grant_id: string }> {
  return requestJson<{ run_id: string; uri: string; pinned: string; size: number; sha256: string; grant_id: string }>(
    "/api/v1/evals/answers/from-run",
    { method: "POST", body: JSON.stringify(payload) },
  );
}

export function fetchSavedFilters(experiment: string): Promise<SavedFiltersResponse> {
  return requestJson<SavedFiltersResponse>(`/api/v1/evals/saved-filters?experiment=${encodeURIComponent(experiment)}`);
}

export function saveFilterPreset(payload: {
  experiment: string;
  name: string;
  filters: EvalFilters;
  description?: string;
  message?: string;
}): Promise<{ saved_filter: SavedFilterRecord; pinned: string; grant_id: string }> {
  return requestJson<{ saved_filter: SavedFilterRecord; pinned: string; grant_id: string }>(
    "/api/v1/evals/saved-filters",
    { method: "POST", body: JSON.stringify(payload) },
  );
}

export function deleteFilterPreset(experiment: string, name: string): Promise<{ deleted: string; grant_id: string }> {
  return requestJson<{ deleted: string; grant_id: string }>(
    `/api/v1/evals/saved-filters/${encodeURIComponent(name)}?experiment=${encodeURIComponent(experiment)}`,
    { method: "DELETE" },
  );
}

export function fetchJudgeProgression(experiment?: string): Promise<JudgeProgressionResponse> {
  const qs = experiment ? `?experiment=${encodeURIComponent(experiment)}` : "";
  return requestJson<JudgeProgressionResponse>(`/api/v1/evals/judges/progression${qs}`);
}

export function fetchWaits(params?: {
  status?: string;
  execution_id?: string;
  session_id?: string;
  kind?: string;
  required_role?: string;
  limit?: number;
}): Promise<WaitsListResponse> {
  const qs = new URLSearchParams();
  if (params?.status) qs.set("status", params.status);
  if (params?.execution_id) qs.set("execution_id", params.execution_id);
  if (params?.session_id) qs.set("session_id", params.session_id);
  if (params?.kind) qs.set("kind", params.kind);
  if (params?.required_role) qs.set("required_role", params.required_role);
  if (params?.limit !== undefined) qs.set("limit", String(params.limit));
  const suffix = qs.toString() ? `?${qs.toString()}` : "";
  return requestJson<WaitsListResponse>(`/api/v1/waits${suffix}`);
}

export function fetchWaitDetail(waitId: string): Promise<WaitDetailResponse> {
  return requestJson<WaitDetailResponse>(`/api/v1/waits/${encodeURIComponent(waitId)}`);
}

export function resolveWait(
  waitId: string,
  payload: {
    decision?: "approved" | "rejected" | "answered" | "cancelled";
    response?: unknown;
    resume?: boolean;
  },
): Promise<WaitResolveResponse> {
  return requestJson<WaitResolveResponse>(`/api/v1/waits/${encodeURIComponent(waitId)}/resolve`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function fetchExecutionSteer(executionId: string): Promise<SteerListResponse> {
  return requestJson<SteerListResponse>(`/api/v1/executions/${encodeURIComponent(executionId)}/steer`);
}

export function postExecutionSteer(
  executionId: string,
  bodyText: string,
  opts?: { idempotencyKey?: string; clientSteerId?: string },
): Promise<SteerPostResponse> {
  const headers: Record<string, string> = {};
  if (opts?.idempotencyKey) {
    headers["Idempotency-Key"] = opts.idempotencyKey;
  }
  const body: Record<string, unknown> = { body_text: bodyText };
  if (opts?.clientSteerId) {
    body.client_steer_id = opts.clientSteerId;
  }
  return requestJson<SteerPostResponse>(`/api/v1/executions/${encodeURIComponent(executionId)}/steer`, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  });
}

export function resumeExecution(executionId: string): Promise<ExecutionResumeResponse> {
  return requestJson<ExecutionResumeResponse>(`/api/v1/executions/${encodeURIComponent(executionId)}/resume`, {
    method: "POST",
  });
}

export async function streamWaitEvents(
  callbacks: {
    onEvent: (event: WaitSseEvent) => void;
    onDone?: () => void;
    onError?: (err: Error) => void;
  },
  options?: {
    after?: number;
    lastEventId?: number;
    executionId?: string;
    once?: boolean;
    signal?: AbortSignal;
  },
): Promise<void> {
  const qs = new URLSearchParams();
  if (options?.after !== undefined && options.after > 0) {
    qs.set("after", String(options.after));
  }
  if (options?.executionId) {
    qs.set("execution_id", options.executionId);
  }
  if (options?.once) {
    qs.set("once", "true");
  }
  const url = qs.toString() ? `/api/v1/waits/events?${qs.toString()}` : "/api/v1/waits/events";
  const headers: Record<string, string> = { Accept: "text/event-stream" };
  if (options?.lastEventId !== undefined && options.lastEventId > 0) {
    headers["Last-Event-ID"] = String(options.lastEventId);
  }
  try {
    const response = await fetch(url, {
      credentials: "include",
      headers,
      signal: options?.signal,
    });
    if (!response.ok) {
      const fallback = response.statusText || "Wait event stream failed";
      let message = fallback;
      let rawDetail: unknown;
      try {
        const body = (await response.json()) as { detail?: unknown };
        if (body && "detail" in body && body.detail !== undefined) {
          rawDetail = body.detail;
          message = formatErrorDetail(body.detail, fallback);
        }
      } catch {
        // non-JSON error
      }
      throw new ApiError(response.status, message, rawDetail);
    }
    if (!response.body) {
      callbacks.onDone?.();
      return;
    }
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    const emitBlock = (block: string) => {
      let eventId: number | null = null;
      let eventName: string | null = null;
      const dataLines: string[] = [];
      for (const rawLine of block.split("\n")) {
        if (!rawLine || rawLine.startsWith(":")) continue;
        if (rawLine.startsWith("id:")) {
          const rawId = rawLine.slice(3).trim();
          if (/^\d+$/.test(rawId)) {
            const parsedId = Number(rawId);
            if (Number.isSafeInteger(parsedId)) {
              eventId = parsedId;
            }
          }
        } else if (rawLine.startsWith("event:")) {
          eventName = rawLine.slice(6).trim() || null;
        } else if (rawLine.startsWith("data:")) {
          dataLines.push(rawLine.startsWith("data: ") ? rawLine.slice(6) : rawLine.slice(5));
        }
      }
      if (dataLines.length === 0) return;
      try {
        const raw = JSON.parse(dataLines.join("\n")) as Record<string, unknown>;
        const payload =
          raw.payload && typeof raw.payload === "object" && !Array.isArray(raw.payload)
            ? (raw.payload as Record<string, unknown>)
            : {};
        const evType =
          eventName ||
          (typeof raw.event_type === "string" && raw.event_type) ||
          (typeof raw.type === "string" && raw.type) ||
          "event";
        const seqVal =
          typeof raw.seq === "number" && Number.isSafeInteger(raw.seq) && raw.seq >= 0 ? raw.seq : eventId;
        callbacks.onEvent({
          seq: seqVal,
          event_type: evType,
          wait_id: typeof raw.wait_id === "string" ? raw.wait_id : undefined,
          execution_id: typeof raw.execution_id === "string" ? raw.execution_id : undefined,
          created_at: typeof raw.created_at === "string" ? raw.created_at : undefined,
          payload,
          raw,
        });
      } catch {
        // ignore malformed frame
      }
    };

    const drainFrames = (flushTrailing: boolean) => {
      let sepIdx = buffer.indexOf("\n\n");
      while (sepIdx >= 0) {
        const block = buffer.slice(0, sepIdx);
        buffer = buffer.slice(sepIdx + 2);
        emitBlock(block);
        sepIdx = buffer.indexOf("\n\n");
      }
      if (flushTrailing && buffer.trim()) {
        emitBlock(buffer);
        buffer = "";
      }
    };

    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        buffer = (buffer + decoder.decode()).replace(/\r\n/g, "\n").replace(/\r/g, "\n");
        drainFrames(true);
        break;
      }
      buffer = (buffer + decoder.decode(value, { stream: true })).replace(/\r\n/g, "\n");
      drainFrames(false);
    }
    callbacks.onDone?.();
  } catch (err) {
    if (options?.signal?.aborted) return;
    callbacks.onError?.(err instanceof Error ? err : new Error("Wait SSE stream error"));
  }
}

export async function streamSse(
  url: string,
  callbacks: {
    onItem: (item: LiveFeedItem) => void;
    onDone?: () => void;
    onError?: (err: Error) => void;
  },
  options?: { lastEventId?: number; signal?: AbortSignal },
): Promise<void> {
  const headers: Record<string, string> = { Accept: "text/event-stream" };
  if (options?.lastEventId && options.lastEventId > 0) {
    headers["Last-Event-ID"] = String(options.lastEventId);
  }
  try {
    const response = await fetch(url, {
      credentials: "include",
      headers,
      signal: options?.signal,
    });
    if (!response.ok) {
      let msg = response.statusText || "Stream failed";
      try {
        const body = (await response.json()) as { detail?: string };
        if (body.detail) msg = body.detail;
      } catch {
        // non-JSON error
      }
      throw new ApiError(response.status, msg);
    }
    if (!response.body) {
      callbacks.onDone?.();
      return;
    }
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    const emitBlock = (block: string) => {
      const dataLines = block
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trim());
      if (dataLines.length > 0) {
        try {
          const parsed = JSON.parse(dataLines.join("\n")) as LiveFeedItem;
          callbacks.onItem(parsed);
        } catch {
          // ignore malformed frame
        }
      }
    };

    const drainFrames = (flushTrailing: boolean) => {
      let sepIdx = buffer.indexOf("\n\n");
      while (sepIdx >= 0) {
        const block = buffer.slice(0, sepIdx);
        buffer = buffer.slice(sepIdx + 2);
        emitBlock(block);
        sepIdx = buffer.indexOf("\n\n");
      }
      if (flushTrailing && buffer.trim()) {
        emitBlock(buffer);
        buffer = "";
      }
    };

    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        buffer = (buffer + decoder.decode()).replace(/\r\n/g, "\n").replace(/\r/g, "\n");
        drainFrames(true);
        break;
      }
      buffer = (buffer + decoder.decode(value, { stream: true })).replace(/\r\n/g, "\n");
      drainFrames(false);
    }
    callbacks.onDone?.();
  } catch (err) {
    if (options?.signal?.aborted) return;
    callbacks.onError?.(err instanceof Error ? err : new Error("SSE stream error"));
  }
}
