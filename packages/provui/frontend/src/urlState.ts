import { ROLES, type EvalFilters, type Role, type SectionId } from "./types.ts";

export interface RouteState {
  pathname: string;
  search: string;
  section: SectionId;
  role: Role;
  q: string;
  appUri: string | null;
  appTab: string;
  appAssetSubpath: string;
  appsKindFilter: string;
  experimentUri: string | null;
  compareUris: string[];
  expTypeFilter: string;
  expAppFilter: string;
  dataUri: string | null;
  dataTab: string;
  dataScheme: string;
  runId: string | null;
  runTab: string;
  auditTab: string;
  auditStatus: string;
  auditAgent: string;
  systemsTab: string;
  evalTab: string;
  evalAssetSubpath: string;
  evalExperiment: string;
  evalRunId: string | null;
  evalFilters: EvalFilters;
  modelUri: string | null;
  modelTab: string;
  modelAt: string;
  modelProvider: string;
  modelEnv: string;
  agentUri: string | null;
  agentTab: string;
  agentAt: string;
  agentIndexTab: "catalog" | "observed";
  observedAgentName: string | null;
  agentDiffLeft: string;
  agentDiffRight: string;
  profileUri: string | null;
  profileTab: string;
  profileAt: string;
  profileStatus: string;
  profileLevel: string;
  imageUri: string | null;
  imageTab: string;
  imageAt: string;
  imageOrigin: string;
  imageKind: string;
  imageSourceKind: string;
  imageEnv: string;
  userAppUri: string | null;
  userAppTab: string;
  userAppProject: string;
  userAppStatus: string;
  userAppSurface: string;
  waitId: string | null;
  waitStatus: string;
  waitKind: string;
  waitRole: string;
  waitExecutionId: string;
}

export interface BreadcrumbItem {
  label: string;
  path?: string;
}

const VALID_ROLES = new Set<string>(ROLES);
const VALID_APP_TABS = new Set(["overview", "apps", "prompts", "skills", "answers"]);
const VALID_DATA_TABS = new Set(["overview", "lineage", "permissions", "implementation"]);
const VALID_RUN_TABS = new Set(["overview", "events", "spans", "access", "io", "telemetry", "replay"]);
const VALID_AUDIT_TABS = new Set(["runs", "jobs", "agents"]);
const VALID_SYSTEMS_TABS = new Set(["all", "stores", "schemes", "entries", "stages", "files", "policies"]);
const VALID_APP_KINDS = new Set(["agent", "eval", "workflow", "service"]);
const VALID_MODEL_TABS = new Set(["overview", "yaml", "runs", "permissions"]);
const VALID_IMAGE_TABS = new Set(["overview", "yaml", "runs", "permissions"]);
const VALID_AGENT_TABS = new Set(["overview", "graph", "yaml", "runs", "permissions"]);
const VALID_PROFILE_TABS = new Set(["overview", "inheritance", "yaml", "bindings", "permissions"]);
const VALID_USER_APP_TABS = new Set(["overview", "profile", "runs", "permissions"]);

export function safeDecode(seg: string): string {
  try {
    return decodeURIComponent(seg);
  } catch {
    return seg;
  }
}

export function encodeUriSegment(seg: string): string {
  // Match provcat.uri._SAFE = "-._~!$&'()*+,;=:@"
  return encodeURIComponent(seg).replace(/%(21|24|26|27|28|29|2A|2B|2C|3B|3D|3A|40)/gi, (m) =>
    String.fromCharCode(parseInt(m.slice(1), 16)),
  );
}

function canonicalSegment(seg: string): string {
  return encodeUriSegment(safeDecode(seg));
}

export function canonicalSegments(path: string): string[] {
  // Mirror provui.web_guard._canonical_segments so client and server resolve '.', '..' and '%2f' identically.
  const stack: string[] = [];
  for (const rawSeg of path.split("/")) {
    if (!rawSeg) continue;
    const decoded = safeDecode(rawSeg);
    for (const part of decoded.split("/")) {
      if (!part || part === ".") continue;
      if (part === "..") {
        if (stack.length > 0) stack.pop();
      } else {
        stack.push(part);
      }
    }
  }
  return stack;
}

export function encodeSubpath(subpath?: string): string {
  if (!subpath) return "";
  const segs = subpath
    .split("/")
    .map((s) => s.trim())
    .filter(Boolean)
    .map(encodeUriSegment);
  return segs.length > 0 ? `/${segs.join("/")}` : "";
}

export function normalizeRunTab(raw: string): string {
  const norm = raw.trim().toLowerCase();
  if (norm === "verify") return "overview";
  if (norm === "payloads") return "events";
  return VALID_RUN_TABS.has(norm) ? norm : "overview";
}

export function appsListPath(kind?: string): string {
  const clean = (kind ?? "").trim().toLowerCase();
  if (clean && clean !== "all" && VALID_APP_KINDS.has(clean)) {
    return `/projects?kind=${encodeURIComponent(clean)}`;
  }
  return "/projects";
}

export function modelUriToPath(uri: string, opts?: { tab?: string; at?: string }): string {
  const [basePart, qsPart] = uri.split("?", 2);
  const clean = basePart.replace(/^model:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/models";
  const segs = clean.split("/");
  if (segs.length >= 2 && segs[segs.length - 1].toLowerCase() === "model.yaml") segs.pop();
  const params = new URLSearchParams();
  const atFromUri = qsPart && qsPart.startsWith("at=") ? qsPart.slice(3) : "";
  const at = opts?.at ?? atFromUri;
  if (at) params.set("at", at);
  const tab = (opts?.tab ?? "").trim().toLowerCase();
  if (tab && tab !== "overview" && VALID_MODEL_TABS.has(tab)) params.set("tab", tab);
  const qs = params.toString();
  return `/models/${segs.map(canonicalSegment).join("/")}${qs ? `?${qs}` : ""}`;
}

export function imageUriToPath(uri: string, opts?: { tab?: string; at?: string }): string {
  const [basePart, qsPart] = uri.split("?", 2);
  const clean = basePart.replace(/^image:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/images";
  const segs = clean.split("/");
  if (segs.length >= 2 && segs[segs.length - 1].toLowerCase() === "image.yaml") segs.pop();
  const params = new URLSearchParams();
  const atFromUri = qsPart && qsPart.startsWith("at=") ? qsPart.slice(3) : "";
  const at = opts?.at ?? atFromUri;
  if (at) params.set("at", at);
  const tab = (opts?.tab ?? "").trim().toLowerCase();
  if (tab && tab !== "overview" && VALID_IMAGE_TABS.has(tab)) params.set("tab", tab);
  const qs = params.toString();
  return `/images/${segs.map(canonicalSegment).join("/")}${qs ? `?${qs}` : ""}`;
}

export function agentUriToPath(uri: string, opts?: { tab?: string; at?: string }): string {
  const [basePart, qsPart] = uri.split("?", 2);
  const clean = basePart.replace(/^agent:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/agents";
  const segs = clean.split("/");
  if (segs.length >= 2 && segs[segs.length - 1].toLowerCase() === "agent.yaml") segs.pop();
  const params = new URLSearchParams();
  const atFromUri = qsPart && qsPart.startsWith("at=") ? qsPart.slice(3) : "";
  const at = opts?.at ?? atFromUri;
  if (at) params.set("at", at);
  const tab = (opts?.tab ?? "").trim().toLowerCase();
  if (tab && tab !== "overview" && VALID_AGENT_TABS.has(tab)) params.set("tab", tab);
  const qs = params.toString();
  return `/agents/${segs.map(canonicalSegment).join("/")}${qs ? `?${qs}` : ""}`;
}

export function observedAgentPath(name: string, opts?: { left?: string; right?: string }): string {
  const clean = name.replace(/^agent:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/agents?tab=observed";
  const params = new URLSearchParams();
  if (opts?.left) params.set("left", opts.left);
  if (opts?.right) params.set("right", opts.right);
  const qs = params.toString();
  return `/agents/observed/${clean.split("/").map(canonicalSegment).join("/")}${qs ? `?${qs}` : ""}`;
}

export function profileUriToPath(uri: string, opts?: { tab?: string; at?: string }): string {
  const [basePart, qsPart] = uri.split("?", 2);
  const clean = basePart.replace(/^profile:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/profiles";
  const segs = clean.split("/");
  if (segs.length >= 2 && segs[segs.length - 1].toLowerCase() === "profile.yaml") segs.pop();
  const params = new URLSearchParams();
  const atFromUri = qsPart && qsPart.startsWith("at=") ? qsPart.slice(3) : "";
  const at = opts?.at ?? atFromUri;
  if (at) params.set("at", at);
  const tab = (opts?.tab ?? "").trim().toLowerCase();
  if (tab && tab !== "overview" && VALID_PROFILE_TABS.has(tab)) params.set("tab", tab);
  const qs = params.toString();
  return `/profiles/${segs.map(canonicalSegment).join("/")}${qs ? `?${qs}` : ""}`;
}

export function userAppUriToPath(uri: string, tab?: string): string {
  const clean = uri.split("?", 1)[0].replace(/^app:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/apps";
  const base = `/apps/${clean.split("/").map(canonicalSegment).join("/")}`;
  const normTab = (tab ?? "").trim().toLowerCase();
  if (!normTab || normTab === "overview" || !VALID_USER_APP_TABS.has(normTab)) return base;
  return `${base}/${encodeURIComponent(normTab)}`;
}

export function appUriToPath(uri: string, tab?: string, subpath?: string): string {
  const clean = uri
    .split("?", 1)[0]
    .replace(/^(project|app):\/\//, "")
    .replace(/^\/+|\/+$/g, "");
  const segs = clean ? clean.split("/").filter(Boolean) : [];
  const isFiveSegUserApp = uri.trim().startsWith("app://") && segs.length >= 5;
  const prefix = isFiveSegUserApp ? "/apps" : "/projects";
  if (segs.length === 0) return prefix;
  const base = `${prefix}/${segs.map(canonicalSegment).join("/")}`;
  const normTab = (tab ?? "").trim().toLowerCase();
  if (!normTab || normTab === "overview") return base;
  return `${base}/${encodeURIComponent(normTab)}${encodeSubpath(subpath)}`;
}

export function dataListPath(scheme?: string): string {
  const clean = (scheme ?? "").trim().toLowerCase();
  return clean && clean !== "all" ? `/data?scheme=${encodeURIComponent(clean)}` : "/data";
}

export function expUriToPath(uri: string): string {
  const clean = uri.split("?", 1)[0].replace(/^experiment:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/experiments";
  return `/experiments/${clean.split("/").map(canonicalSegment).join("/")}`;
}

export function dataUriToPath(uri: string, tab?: string): string {
  const idx = uri.indexOf("?at=");
  const base = idx >= 0 ? uri.slice(0, idx) : uri;
  const at = idx >= 0 ? uri.slice(idx + 4) : "";
  const sep = base.indexOf("://");
  if (sep < 0) return "/data";
  const scheme = base.slice(0, sep);
  const rawRest = base.slice(sep + 3);
  const isRooted = rawRest.startsWith("/");
  const rest = rawRest.replace(/^\/+|\/+$/g, "");
  const encodedRest = rest
    ? `/${rest
        .split("/")
        .map((s) => canonicalSegment(s))
        .join("/")}`
    : "";
  const qsParams = new URLSearchParams();
  if (isRooted) qsParams.set("root", "1");
  if (at) qsParams.set("at", at);
  const normTab = (tab ?? "").trim().toLowerCase();
  if (normTab && normTab !== "overview" && VALID_DATA_TABS.has(normTab)) {
    qsParams.set("tab", normTab);
  }
  const qs = qsParams.toString();
  return `/data/${encodeURIComponent(scheme)}${encodedRest}${qs ? `?${qs}` : ""}`;
}

export function compareExpsPath(uris: string[]): string {
  const params = new URLSearchParams();
  for (const u of uris) {
    const clean = u.split("?", 1)[0].trim();
    if (clean) params.append("uris", clean);
  }
  return `/experiments/compare?${params.toString()}`;
}

export function runPath(runId: string, tab?: string): string {
  const base = `/runs/${encodeURIComponent(runId)}`;
  const norm = tab ? normalizeRunTab(tab) : "overview";
  return norm === "overview" ? base : `${base}/${encodeURIComponent(norm)}`;
}

export function auditPath(tab?: string, opts?: { status?: string; agent?: string }): string {
  const norm = (tab ?? "runs").trim().toLowerCase();
  const safeTab = VALID_AUDIT_TABS.has(norm) ? norm : "runs";
  const base = safeTab === "runs" ? "/audit" : `/audit/${encodeURIComponent(safeTab)}`;
  const params = new URLSearchParams();
  if (safeTab === "runs" && opts?.status) {
    params.set("status", opts.status);
  }
  if (safeTab === "agents" && opts?.agent) {
    params.set("agent", opts.agent);
  }
  const qs = params.toString();
  return qs ? `${base}?${qs}` : base;
}

export function waitPath(waitId: string): string {
  const clean = waitId.trim();
  return clean ? `/waits/${encodeURIComponent(clean)}` : "/waits";
}

export function waitsListPath(opts?: {
  status?: string;
  kind?: string;
  requiredRole?: string;
  executionId?: string;
}): string {
  const params = new URLSearchParams();
  if (opts?.status) params.set("status", opts.status);
  if (opts?.kind) params.set("kind", opts.kind);
  if (opts?.requiredRole) params.set("required_role", opts.requiredRole);
  if (opts?.executionId) params.set("execution_id", opts.executionId);
  const qs = params.toString();
  return qs ? `/waits?${qs}` : "/waits";
}

export function systemsPath(tab?: string): string {
  const norm = (tab ?? "all").trim().toLowerCase();
  if (!norm || norm === "all" || !VALID_SYSTEMS_TABS.has(norm)) {
    return "/systems";
  }
  return `/systems/${encodeURIComponent(norm)}`;
}

const EVAL_FILTER_KEYS: readonly (keyof EvalFilters)[] = [
  "question",
  "model",
  "setup",
  "input",
  "status",
  "judge",
  "verdict",
  "disagree",
  "elo_status",
  "saved_filter",
];

export function evalWorkbenchPath(
  experimentUri: string,
  tab: string,
  filters?: EvalFilters,
  runId?: string | null,
  subpath?: string,
): string {
  const params = new URLSearchParams();
  if (filters) {
    for (const k of EVAL_FILTER_KEYS) {
      const v = filters[k];
      if (v) params.set(k, v);
    }
  }
  const cleanExp = experimentUri.split("?", 1)[0].replace(/^experiment:\/\//, "").replace(/^\/+|\/+$/g, "");
  const cleanTab = (tab || "info").trim().toLowerCase();
  if (cleanExp) {
    const expSegs = cleanExp.split("/").map(canonicalSegment).join("/");
    const suffix = runId
      ? `runs/${encodeURIComponent(runId)}`
      : `${encodeURIComponent(cleanTab)}${encodeSubpath(subpath)}`;
    const qs = params.toString();
    return `/evaluations/${expSegs}/${suffix}${qs ? `?${qs}` : ""}`;
  }
  if (cleanTab && cleanTab !== "info") {
    const fullTab = subpath ? `${cleanTab}/${subpath.replace(/^\/+|\/+$/g, "")}` : cleanTab;
    params.set("tab", fullTab);
  }
  if (runId) params.set("run", runId);
  const qs = params.toString();
  return qs ? `/evaluations?${qs}` : "/evaluations";
}

export function parseRoute(pathname: string, search: string, defaultRole: Role): RouteState {
  const params = new URLSearchParams(search);
  const rawRole = params.get("role") ?? defaultRole;
  const role: Role = VALID_ROLES.has(rawRole) ? (rawRole as Role) : defaultRole;
  const q = params.get("q") ?? "";

  const parts = canonicalSegments(pathname);
  const normalizedPath = parts.length > 0 ? `/${parts.map(encodeUriSegment).join("/")}` : "/";
  const head = parts[0] ?? "";

  let section: SectionId = "dashboard";
  let appUri: string | null = null;
  let appTab = "overview";
  let appAssetSubpath = "";
  const rawAppsKind = (params.get("kind") ?? "").trim().toLowerCase();
  const appsKindFilter = VALID_APP_KINDS.has(rawAppsKind) ? rawAppsKind : "";
  let experimentUri: string | null = null;
  let compareUris: string[] = [];
  let dataUri: string | null = null;
  let dataTab = "overview";
  const dataScheme = (params.get("scheme") ?? "").trim().toLowerCase();
  let runId: string | null = null;
  let runTab = "overview";
  let auditTab = "runs";
  let auditStatus = "";
  let auditAgent = "";
  let systemsTab = "all";
  let evalTab = "info";
  let evalAssetSubpath = "";
  let evalExperiment = params.get("experiment") ?? "";
  let evalRunId: string | null = params.get("run");
  const evalFilters: EvalFilters = {};
  for (const k of EVAL_FILTER_KEYS) {
    const v = params.get(k);
    if (v) evalFilters[k] = v;
  }

  let modelUri: string | null = null;
  let modelTab = "overview";
  const modelAt = params.get("at") ?? "";
  const modelProvider = params.get("provider") ?? "";
  const modelEnv = params.get("env") ?? "";

  let agentUri: string | null = null;
  let agentTab = "overview";
  const agentAt = params.get("at") ?? "";
  let agentIndexTab: "catalog" | "observed" = (params.get("tab") ?? "").toLowerCase() === "observed" ? "observed" : "catalog";
  let observedAgentName: string | null = null;
  const agentDiffLeft = params.get("left") ?? "";
  const agentDiffRight = params.get("right") ?? "";

  let profileUri: string | null = null;
  let profileTab = "overview";
  const profileAt = params.get("at") ?? "";
  const profileStatus = params.get("status") ?? "";
  const profileLevel = params.get("level") ?? "";

  let imageUri: string | null = null;
  let imageTab = "overview";
  const imageAt = params.get("at") ?? "";
  const imageOrigin = params.get("origin") ?? "";
  const imageKind = params.get("kind") ?? "";
  const imageSourceKind = params.get("source_kind") ?? "";
  const imageEnv = params.get("env") ?? "";

  let userAppUri: string | null = null;
  let userAppTab = "overview";
  const userAppProject = params.get("project") ?? "";
  const userAppStatus = params.get("status") ?? "";
  const userAppSurface = params.get("surface") ?? "";

  let waitId: string | null = null;
  const waitStatus = params.get("status") ?? "";
  const waitKind = params.get("kind") ?? "";
  const waitRole = params.get("required_role") ?? "";
  const waitExecutionId = params.get("execution_id") ?? "";

  if (head === "projects") {
    section = "projects";
    if (parts.length >= 5) {
      appUri = `project://${parts.slice(1, 5).map(encodeUriSegment).join("/")}`;
      const rest = parts.slice(5);
      const tabFromQuery = canonicalSegments(params.get("tab") ?? "");
      const rawTab = (rest[0] ?? tabFromQuery[0] ?? "overview").toLowerCase();
      appTab = VALID_APP_TABS.has(rawTab) ? rawTab : "overview";
      appAssetSubpath = rest.length > 0 ? rest.slice(1).join("/") : tabFromQuery.slice(1).join("/");
    } else if (parts.length > 1) {
      appUri = `project://${parts.slice(1).map(encodeUriSegment).join("/")}`;
    }
  } else if (head === "apps") {
    section = "apps";
    if (parts.length >= 6) {
      userAppUri = `app://${parts.slice(1, 6).map(encodeUriSegment).join("/")}`;
      const rawTab = (parts[6] ?? params.get("tab") ?? "overview").toLowerCase();
      userAppTab = VALID_USER_APP_TABS.has(rawTab) ? rawTab : "overview";
    } else if (parts.length > 1) {
      userAppUri = `app://${parts.slice(1).map(encodeUriSegment).join("/")}`;
    }
  } else if (head === "models") {
    section = "models";
    if (parts.length > 1) {
      const mSegs = parts.slice(1);
      if (mSegs.length >= 2 && mSegs[mSegs.length - 1].toLowerCase() === "model.yaml") mSegs.pop();
      modelUri = `model://${mSegs.map(encodeUriSegment).join("/")}`;
      const rawTab = (params.get("tab") ?? "overview").toLowerCase();
      modelTab = VALID_MODEL_TABS.has(rawTab) ? rawTab : "overview";
    }
  } else if (head === "agents") {
    section = "agents";
    if (parts.length >= 2 && parts[1].toLowerCase() === "observed") {
      agentIndexTab = "observed";
      if (parts.length >= 3) {
        observedAgentName = parts.slice(2).join("/");
      }
    } else if (parts.length > 1) {
      const aSegs = parts.slice(1);
      if (aSegs.length >= 2 && aSegs[aSegs.length - 1].toLowerCase() === "agent.yaml") aSegs.pop();
      agentUri = `agent://${aSegs.map(encodeUriSegment).join("/")}`;
      const rawTab = (params.get("tab") ?? "overview").toLowerCase();
      agentTab = VALID_AGENT_TABS.has(rawTab) ? rawTab : "overview";
    }
  } else if (head === "profiles") {
    section = "profiles";
    if (parts.length > 1) {
      const pSegs = parts.slice(1);
      if (pSegs.length >= 2 && pSegs[pSegs.length - 1].toLowerCase() === "profile.yaml") pSegs.pop();
      profileUri = `profile://${pSegs.map(encodeUriSegment).join("/")}`;
      const rawTab = (params.get("tab") ?? "overview").toLowerCase();
      profileTab = VALID_PROFILE_TABS.has(rawTab) ? rawTab : "overview";
    }
  } else if (head === "images") {
    section = "images";
    if (parts.length > 1) {
      const iSegs = parts.slice(1);
      if (iSegs.length >= 2 && iSegs[iSegs.length - 1].toLowerCase() === "image.yaml") iSegs.pop();
      imageUri = `image://${iSegs.map(encodeUriSegment).join("/")}`;
      const rawTab = (params.get("tab") ?? "overview").toLowerCase();
      imageTab = VALID_IMAGE_TABS.has(rawTab) ? rawTab : "overview";
    }
  } else if (head === "experiments") {
    section = "experiments";
    if ((parts[1] ?? "") === "compare") {
      compareUris = params.getAll("uris").filter(Boolean);
    } else if (parts.length >= 6) {
      experimentUri = `experiment://${parts.slice(1, 6).map(encodeUriSegment).join("/")}`;
    } else if (parts.length > 1) {
      experimentUri = `experiment://${parts.slice(1).map(encodeUriSegment).join("/")}`;
    }
  } else if (head === "evaluations") {
    section = "evaluations";
    if (parts.length >= 6) {
      evalExperiment = `experiment://${parts.slice(1, 6).map(encodeUriSegment).join("/")}`;
      const rest = parts.slice(6);
      if (rest[0] === "runs" && rest[1]) {
        evalTab = "runs";
        evalRunId = rest[1];
      } else if (rest.length > 0) {
        evalTab = rest[0].toLowerCase();
        evalAssetSubpath = rest.slice(1).join("/");
        if (evalTab !== "runs") {
          evalRunId = null;
        }
      } else {
        const qTabParts = canonicalSegments(params.get("tab") ?? "");
        evalTab = (qTabParts[0] ?? (evalRunId ? "runs" : "info")).toLowerCase();
        evalAssetSubpath = qTabParts.slice(1).join("/");
        if (evalTab !== "runs") {
          evalRunId = null;
        }
      }
    } else if (parts.length >= 2) {
      evalTab = parts[1].toLowerCase();
      evalAssetSubpath = parts.slice(2).join("/");
      if (evalTab !== "runs") {
        evalRunId = null;
      }
    } else {
      const qTabParts = canonicalSegments(params.get("tab") ?? "");
      evalTab = (qTabParts[0] ?? (evalRunId ? "runs" : "info")).toLowerCase();
      evalAssetSubpath = qTabParts.slice(1).join("/");
      if (evalTab !== "runs") {
        evalRunId = null;
      }
    }
  } else if (head === "prompts" || head === "skills" || head === "answers") {
    section = "data";
    const scheme = head.slice(0, -1);
    const rawDataTab = (params.get("tab") ?? "overview").toLowerCase();
    dataTab = VALID_DATA_TABS.has(rawDataTab) ? rawDataTab : "overview";
    if (parts.length > 1) {
      const rest = parts.slice(1).map(encodeUriSegment).join("/");
      const at = params.get("at");
      dataUri = `${scheme}://${rest}${at ? `?at=${at}` : ""}`;
    }
  } else if (head === "data") {
    section = "data";
    const rawDataTab = (params.get("tab") ?? "overview").toLowerCase();
    dataTab = VALID_DATA_TABS.has(rawDataTab) ? rawDataTab : "overview";
    if (parts.length > 1) {
      const scheme = parts[1];
      const rest = parts.slice(2).map(encodeUriSegment).join("/");
      const isRooted = params.get("root") === "1";
      const at = params.get("at");
      dataUri = `${scheme}://${isRooted ? "/" : ""}${rest}${at ? `?at=${at}` : ""}`;
    }
  } else if (head === "runs" && parts.length > 1) {
    section = "audit";
    runId = parts[1];
    runTab = normalizeRunTab(parts[2] ?? params.get("tab") ?? "overview");
  } else if (head === "audit" || head === "runs") {
    section = "audit";
    const rawAuditTab = (parts[1] ?? params.get("tab") ?? "runs").toLowerCase();
    auditTab = VALID_AUDIT_TABS.has(rawAuditTab) ? rawAuditTab : "runs";
    auditStatus = params.get("status") ?? "";
    auditAgent = params.get("agent") ?? "";
  } else if (head === "waits") {
    section = "waits";
    if (parts.length > 1) {
      waitId = parts[1];
    }
  } else if (head === "systems") {
    section = "systems";
    const rawSysTab = (parts[1] ?? params.get("tab") ?? "all").toLowerCase();
    systemsTab = VALID_SYSTEMS_TABS.has(rawSysTab) ? rawSysTab : "all";
  } else {
    section = "dashboard";
  }

  return {
    pathname: normalizedPath,
    search,
    section,
    role,
    q,
    appUri,
    appTab,
    appAssetSubpath,
    appsKindFilter,
    experimentUri,
    compareUris,
    expTypeFilter: params.get("type") ?? "",
    expAppFilter: params.get("app") ?? "",
    dataUri,
    dataTab,
    dataScheme,
    runId,
    runTab,
    auditTab,
    auditStatus,
    auditAgent,
    systemsTab,
    evalTab,
    evalAssetSubpath,
    evalExperiment,
    evalRunId,
    evalFilters,
    modelUri,
    modelTab,
    modelAt,
    modelProvider,
    modelEnv,
    agentUri,
    agentTab,
    agentAt,
    agentIndexTab,
    observedAgentName,
    agentDiffLeft,
    agentDiffRight,
    profileUri,
    profileTab,
    profileAt,
    profileStatus,
    profileLevel,
    imageUri,
    imageTab,
    imageAt,
    imageOrigin,
    imageKind,
    imageSourceKind,
    imageEnv,
    userAppUri,
    userAppTab,
    userAppProject,
    userAppStatus,
    userAppSurface,
    waitId,
    waitStatus,
    waitKind,
    waitRole,
    waitExecutionId,
  };
}

export function withPreservedParams(targetPath: string, currentRole: Role, defaultRole: Role): string {
  const [pathOnly, existingQs] = targetPath.split("?", 2);
  const params = new URLSearchParams(existingQs ?? "");
  if (currentRole !== defaultRole && !params.has("role")) {
    params.set("role", currentRole);
  }
  const qs = params.toString();
  return qs ? `${pathOnly}?${qs}` : pathOnly;
}

export function buildBreadcrumbs(route: RouteState): BreadcrumbItem[] {
  const crumbs: BreadcrumbItem[] = [{ label: "Home", path: "/" }];

  if (route.section === "dashboard") {
    return [{ label: "Dashboard" }];
  }

  if (route.section === "apps") {
    if (!route.userAppUri) {
      crumbs.push({ label: "Apps" });
      return crumbs;
    }
    crumbs.push({ label: "Apps", path: "/apps" });
    const segs = route.userAppUri.replace(/^app:\/\//, "").split("/").map(safeDecode);
    if (segs.length >= 5) {
      const projUri = `project://${segs.slice(0, 4).map(encodeUriSegment).join("/")}`;
      crumbs.push({ label: segs[3], path: appUriToPath(projUri) });
      if (route.userAppTab !== "overview") {
        crumbs.push({ label: segs[4], path: userAppUriToPath(route.userAppUri) });
        crumbs.push({ label: route.userAppTab });
      } else {
        crumbs.push({ label: segs[4] });
      }
    } else {
      crumbs.push({ label: segs[segs.length - 1] || route.userAppUri });
    }
    return crumbs;
  }

  if (route.section === "models") {
    if (!route.modelUri) {
      crumbs.push({ label: "Models" });
      return crumbs;
    }
    crumbs.push({ label: "Models", path: "/models" });
    const segs = route.modelUri.replace(/^model:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.modelUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    if (route.modelTab !== "overview") {
      crumbs.push({ label: name, path: modelUriToPath(route.modelUri, { at: route.modelAt }) });
      crumbs.push({ label: route.modelTab });
    } else {
      crumbs.push({ label: name });
    }
    return crumbs;
  }

  if (route.section === "agents") {
    if (route.observedAgentName) {
      crumbs.push({ label: "Agents", path: "/agents?tab=observed" });
      crumbs.push({ label: "observed", path: "/agents?tab=observed" });
      crumbs.push({ label: route.observedAgentName });
      return crumbs;
    }
    if (!route.agentUri) {
      crumbs.push({ label: "Agents" });
      return crumbs;
    }
    crumbs.push({ label: "Agents", path: "/agents" });
    const segs = route.agentUri.replace(/^agent:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.agentUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    if (route.agentTab !== "overview") {
      crumbs.push({ label: name, path: agentUriToPath(route.agentUri, { at: route.agentAt }) });
      crumbs.push({ label: route.agentTab });
    } else {
      crumbs.push({ label: name });
    }
    return crumbs;
  }

  if (route.section === "profiles") {
    if (!route.profileUri) {
      crumbs.push({ label: "Profiles" });
      return crumbs;
    }
    crumbs.push({ label: "Profiles", path: "/profiles" });
    const segs = route.profileUri.replace(/^profile:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.profileUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    if (route.profileTab !== "overview") {
      crumbs.push({ label: name, path: profileUriToPath(route.profileUri, { at: route.profileAt }) });
      crumbs.push({ label: route.profileTab });
    } else {
      crumbs.push({ label: name });
    }
    return crumbs;
  }

  if (route.section === "images") {
    if (!route.imageUri) {
      crumbs.push({ label: "Images" });
      return crumbs;
    }
    crumbs.push({ label: "Images", path: "/images" });
    const segs = route.imageUri.replace(/^image:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.imageUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    if (route.imageTab !== "overview") {
      crumbs.push({ label: name, path: imageUriToPath(route.imageUri, { at: route.imageAt }) });
      crumbs.push({ label: route.imageTab });
    } else {
      crumbs.push({ label: name });
    }
    return crumbs;
  }

  if (route.section === "projects") {
    if (!route.appUri) {
      if (route.appsKindFilter) {
        crumbs.push({ label: "Projects", path: "/projects" });
        crumbs.push({ label: `kind: ${route.appsKindFilter}` });
      } else {
        crumbs.push({ label: "Projects" });
      }
      return crumbs;
    }
    crumbs.push({ label: "Projects", path: "/projects" });
    const segs = route.appUri.replace(/^(project|app):\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.appUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    if (route.appTab !== "overview") {
      crumbs.push({ label: name, path: appUriToPath(route.appUri) });
      if (route.appAssetSubpath) {
        crumbs.push({ label: route.appTab, path: appUriToPath(route.appUri, route.appTab) });
        crumbs.push({ label: route.appAssetSubpath });
      } else {
        crumbs.push({ label: route.appTab });
      }
    } else {
      crumbs.push({ label: name });
    }
    return crumbs;
  }

  if (route.section === "experiments") {
    if (route.pathname === "/experiments/compare") {
      crumbs.push({ label: "Experiments", path: "/experiments" });
      crumbs.push({ label: "Compare" });
      return crumbs;
    }
    if (!route.experimentUri) {
      crumbs.push({ label: "Experiments" });
      if (route.expTypeFilter) {
        crumbs.push({ label: `type: ${route.expTypeFilter}` });
      }
      return crumbs;
    }
    crumbs.push({ label: "Experiments", path: "/experiments" });
    const segs = route.experimentUri.replace(/^experiment:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.experimentUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    crumbs.push({ label: name });
    return crumbs;
  }

  if (route.section === "evaluations") {
    if (!route.evalExperiment) {
      if (route.evalTab !== "info") {
        crumbs.push({ label: "Evaluations", path: "/evaluations" });
        crumbs.push({ label: route.evalTab });
      } else {
        crumbs.push({ label: "Evaluations" });
      }
      return crumbs;
    }
    crumbs.push({ label: "Evaluations", path: "/evaluations" });
    const expName = route.evalExperiment.replace(/^experiment:\/\//, "").split("/").pop() ?? route.evalExperiment;
    if (route.evalRunId) {
      crumbs.push({ label: expName, path: evalWorkbenchPath(route.evalExperiment, "runs", route.evalFilters) });
      crumbs.push({ label: route.evalRunId });
    } else if (route.evalTab !== "info") {
      crumbs.push({ label: expName, path: evalWorkbenchPath(route.evalExperiment, "info") });
      if (route.evalAssetSubpath) {
        crumbs.push({ label: route.evalTab, path: evalWorkbenchPath(route.evalExperiment, route.evalTab) });
        crumbs.push({ label: route.evalAssetSubpath });
      } else {
        crumbs.push({ label: route.evalTab });
      }
    } else {
      crumbs.push({ label: expName });
    }
    return crumbs;
  }

  if (route.section === "data") {
    if (!route.dataUri) {
      crumbs.push({ label: "Data" });
      return crumbs;
    }
    crumbs.push({ label: "Data", path: "/data" });
    const base = route.dataUri.split("?at=", 1)[0];
    const sep = base.indexOf("://");
    const scheme = sep >= 0 ? base.slice(0, sep) : "";
    const rest = sep >= 0 ? base.slice(sep + 3) : base;
    const isRooted = rest.startsWith("/");
    const prefixHead = isRooted ? `${scheme}:///` : `${scheme}://`;
    const segs = rest.split("/").filter(Boolean);
    segs.forEach((seg, idx) => {
      const isLast = idx === segs.length - 1;
      const label = safeDecode(seg);
      const prefixUri = `${prefixHead}${segs.slice(0, idx + 1).join("/")}`;
      const keepLink = !isLast || route.dataTab !== "overview";
      crumbs.push(keepLink ? { label, path: dataUriToPath(prefixUri) } : { label });
    });
    if (route.dataTab !== "overview") {
      crumbs.push({ label: route.dataTab });
    }
    return crumbs;
  }

  if (route.section === "audit") {
    if (route.runId) {
      crumbs.push({ label: "Audit & Runs", path: "/audit" });
      if (route.runTab !== "overview") {
        crumbs.push({ label: route.runId, path: runPath(route.runId) });
        crumbs.push({ label: route.runTab });
      } else {
        crumbs.push({ label: route.runId });
      }
      return crumbs;
    }
    if (route.auditTab !== "runs") {
      crumbs.push({ label: "Audit & Runs", path: "/audit" });
      if (route.auditTab === "agents" && route.auditAgent) {
        crumbs.push({ label: "agents", path: auditPath("agents") });
        crumbs.push({ label: route.auditAgent });
      } else {
        crumbs.push({ label: route.auditTab });
      }
      return crumbs;
    }
    crumbs.push({ label: "Audit & Runs" });
    return crumbs;
  }

  if (route.section === "waits") {
    if (route.waitId) {
      crumbs.push({ label: "Approvals & Forms", path: "/waits" });
      crumbs.push({ label: route.waitId });
      return crumbs;
    }
    crumbs.push({ label: "Approvals & Forms" });
    return crumbs;
  }

  if (route.section === "systems") {
    if (route.systemsTab !== "all") {
      crumbs.push({ label: "Systems", path: "/systems" });
      crumbs.push({ label: route.systemsTab });
      return crumbs;
    }
    crumbs.push({ label: "Systems" });
    return crumbs;
  }

  return crumbs;
}
