import type { DashboardSummary, Role, SessionResponse, SystemHealth, ToursResponse } from "./types";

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
