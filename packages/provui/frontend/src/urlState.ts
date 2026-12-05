import { ROLES, SECTIONS, type CatalogTab, type Role, type SectionId } from "./types";

export interface NavState {
  section: SectionId;
  role: Role;
  q: string;
  tab: CatalogTab;
  uri: string;
}

const VALID_SECTIONS = new Set<string>(SECTIONS.map((s) => s.id));
const VALID_ROLES = new Set<string>(ROLES);
const VALID_TABS = new Set<string>(["data", "apps", "config"]);

export function parseNavState(search: string, defaultRole: Role): NavState {
  const params = new URLSearchParams(search);
  const rawSection = params.get("section") ?? "dashboard";
  const rawRole = params.get("role") ?? defaultRole;
  const rawTabParam = params.get("tab") ?? "data";
  const normalizedTab = rawTabParam === "browser" ? "data" : rawTabParam;
  return {
    section: VALID_SECTIONS.has(rawSection) ? (rawSection as SectionId) : "dashboard",
    role: VALID_ROLES.has(rawRole) ? (rawRole as Role) : defaultRole,
    q: params.get("q") ?? "",
    tab: VALID_TABS.has(normalizedTab) ? (normalizedTab as CatalogTab) : "data",
    uri: params.get("uri") ?? "",
  };
}

export function buildNavSearch(state: NavState): string {
  const params = new URLSearchParams();
  params.set("section", state.section);
  params.set("role", state.role);
  if (state.q.trim()) {
    params.set("q", state.q.trim());
  }
  if (state.section === "catalog") {
    params.set("tab", state.tab);
    if (state.uri.trim()) {
      params.set("uri", state.uri.trim());
    }
  }
  return `?${params.toString()}`;
}
