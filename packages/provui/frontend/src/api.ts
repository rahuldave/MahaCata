import type {
  AppShowResponse,
  AppsListResponse,
  CatalogCatResponse,
  CatalogConfigResponse,
  CatalogItemsResponse,
  CatalogLsResponse,
  CatalogPermissionsResponse,
  CatalogResolveResponse,
  CatalogStatResponse,
  DashboardSummary,
  DeleteElementResponse,
  LineageResponse,
  PinnedApp,
  RegisterTourAppsResponse,
  Role,
  SessionResponse,
  SystemHealth,
  ToursResponse,
} from "./types";

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

async function requestJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    credentials: "include",
    headers: {
      "Content-Type": "application/json",
      ...(init?.headers ?? {}),
    },
    ...init,
  });
  if (!res.ok) {
    let detail = res.statusText || `HTTP ${res.status}`;
    try {
      const body = (await res.json()) as { detail?: string };
      if (body.detail) {
        detail = body.detail;
      }
    } catch {
      // Keep HTTP status detail when response body is not JSON.
    }
    throw new ApiError(res.status, detail);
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

export function fetchTours(): Promise<ToursResponse> {
  return requestJson<ToursResponse>("/api/v1/tours");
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
  const uri = typeof payload.uri === "string" ? payload.uri : typeof payload.prefix === "string" ? payload.prefix : "config";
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

export function fetchApps(prefix?: string): Promise<AppsListResponse> {
  const qs = prefix ? `?prefix=${encodeURIComponent(prefix)}` : "";
  return requestJson<AppsListResponse>(`/api/v1/apps${qs}`);
}

export function showApp(uri: string): Promise<AppShowResponse> {
  const params = new URLSearchParams({ uri });
  return requestJson<AppShowResponse>(`/api/v1/apps/show?${params.toString()}`);
}

export function upsertApp(payload: {
  uri: string;
  kind: string;
  description: string;
  owner: string;
  default_experiment?: string | null;
  canary_experiments?: string[];
  experiments: string[];
  agents: string[];
  entrypoint: string;
  supports_online: boolean;
}): Promise<{ app: PinnedApp; grant_id: string }> {
  const params = new URLSearchParams({ uri: payload.uri });
  return requestJson(`/api/v1/apps?${params.toString()}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function registerTourApps(payload?: {
  org?: string;
  team?: string;
  env?: string;
  tour_ids?: string[];
  message?: string;
}): Promise<RegisterTourAppsResponse> {
  return requestJson<RegisterTourAppsResponse>("/api/v1/apps/tours", {
    method: "POST",
    body: JSON.stringify(payload ?? {}),
  });
}

export function fetchEvidenceLineage(uri: string): Promise<LineageResponse> {
  const params = new URLSearchParams({ uri });
  return requestJson<LineageResponse>(`/api/v1/evidence/lineage?${params.toString()}`);
}
