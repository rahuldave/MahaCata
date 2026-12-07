import { ROLES, type EvalFilters, type Role, type SectionId } from "./types";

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

export function appUriToPath(uri: string, tab?: string, subpath?: string): string {
  const isLegacyApp = uri.trim().startsWith("app://");
  const prefix = isLegacyApp ? "/apps" : "/projects";
  const clean = uri
    .split("?", 1)[0]
    .replace(/^(project|app):\/\//, "")
    .replace(/^\/+|\/+$/g, "");
  if (!clean) return prefix;
  const base = `${prefix}/${clean.split("/").map(canonicalSegment).join("/")}`;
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

  if (head === "projects" || head === "apps") {
    section = "projects";
    const isFiveSegUserApp =
      head === "apps" && parts.length >= 6 && !VALID_APP_TABS.has(parts[5].toLowerCase()) && parts[5].toLowerCase() !== "runs";
    if (isFiveSegUserApp) {
      appUri = `project://${parts.slice(1, 5).map(encodeUriSegment).join("/")}`;
      appTab = "apps";
      appAssetSubpath = parts.slice(5).join("/");
    } else {
      const uriScheme = head === "apps" ? "app" : "project";
      if (parts.length >= 5) {
        appUri = `${uriScheme}://${parts.slice(1, 5).map(encodeUriSegment).join("/")}`;
        const rest = parts.slice(5);
        const tabFromQuery = canonicalSegments(params.get("tab") ?? "");
        const rawTab = (rest[0] ?? tabFromQuery[0] ?? "overview").toLowerCase();
        appTab = VALID_APP_TABS.has(rawTab) ? rawTab : "overview";
        appAssetSubpath = rest.length > 0 ? rest.slice(1).join("/") : tabFromQuery.slice(1).join("/");
      } else if (parts.length > 1) {
        appUri = `${uriScheme}://${parts.slice(1).map(encodeUriSegment).join("/")}`;
      }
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
  } else if (
    head === "models" ||
    head === "agents" ||
    head === "prompts" ||
    head === "skills" ||
    head === "answers" ||
    head === "profiles"
  ) {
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
