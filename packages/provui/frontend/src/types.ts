export type Role = "researcher" | "user" | "systems" | "compliance" | "executive";

export type SectionId = "dashboard" | "catalog" | "runs" | "evidence" | "tours" | "governance";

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
