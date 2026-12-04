import { ROLES, SECTIONS, type Role, type SectionId } from "./types";

export interface NavState {
  section: SectionId;
  role: Role;
  q: string;
}

const VALID_SECTIONS = new Set<string>(SECTIONS.map((s) => s.id));
const VALID_ROLES = new Set<string>(ROLES);

export function parseNavState(search: string, defaultRole: Role): NavState {
  const params = new URLSearchParams(search);
  const rawSection = params.get("section") ?? "dashboard";
  const rawRole = params.get("role") ?? defaultRole;
  return {
    section: VALID_SECTIONS.has(rawSection) ? (rawSection as SectionId) : "dashboard",
    role: VALID_ROLES.has(rawRole) ? (rawRole as Role) : defaultRole,
    q: params.get("q") ?? "",
  };
}

export function buildNavSearch(state: NavState): string {
  const params = new URLSearchParams();
  params.set("section", state.section);
  params.set("role", state.role);
  if (state.q.trim()) {
    params.set("q", state.q.trim());
  }
  return `?${params.toString()}`;
}
