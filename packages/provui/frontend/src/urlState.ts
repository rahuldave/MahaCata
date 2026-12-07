import { ROLES, type Role, type SectionId } from "./types";

export interface RouteState {
  pathname: string;
  search: string;
  section: SectionId;
  role: Role;
  q: string;
  appUri: string | null;
  experimentUri: string | null;
  compareUris: string[];
  expTypeFilter: string;
  expAppFilter: string;
  dataUri: string | null;
  runId: string | null;
  evalTab: string;
  evalExperiment: string;
}

export interface BreadcrumbItem {
  label: string;
  path?: string;
}

const VALID_ROLES = new Set<string>(ROLES);

export function safeDecode(seg: string): string {
  try {
    return decodeURIComponent(seg);
  } catch {
    return seg;
  }
}

function canonicalSegment(seg: string): string {
  return encodeURIComponent(safeDecode(seg));
}

export function appUriToPath(uri: string): string {
  const clean = uri.split("?", 1)[0].replace(/^app:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/apps";
  return `/apps/${clean.split("/").map(canonicalSegment).join("/")}`;
}

export function expUriToPath(uri: string): string {
  const clean = uri.split("?", 1)[0].replace(/^experiment:\/\//, "").replace(/^\/+|\/+$/g, "");
  if (!clean) return "/experiments";
  return `/experiments/${clean.split("/").map(canonicalSegment).join("/")}`;
}

export function dataUriToPath(uri: string): string {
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

export function runPath(runId: string): string {
  return `/runs/${encodeURIComponent(runId)}`;
}

export function parseRoute(pathname: string, search: string, defaultRole: Role): RouteState {
  const params = new URLSearchParams(search);
  const rawRole = params.get("role") ?? defaultRole;
  const role: Role = VALID_ROLES.has(rawRole) ? (rawRole as Role) : defaultRole;
  const q = params.get("q") ?? "";

  const normalizedPath = pathname.replace(/\/+$/, "") || "/";
  const rawParts = normalizedPath === "/" ? [] : normalizedPath.slice(1).split("/");
  const head = safeDecode(rawParts[0] ?? "");

  let section: SectionId = "dashboard";
  let appUri: string | null = null;
  let experimentUri: string | null = null;
  let compareUris: string[] = [];
  let dataUri: string | null = null;
  let runId: string | null = null;

  if (head === "apps") {
    section = "apps";
    if (rawParts.length > 1) {
      appUri = `app://${rawParts.slice(1).map(canonicalSegment).join("/")}`;
    }
  } else if (head === "experiments") {
    section = "experiments";
    if (safeDecode(rawParts[1] ?? "") === "compare") {
      compareUris = params.getAll("uris").filter(Boolean);
    } else if (rawParts.length > 1) {
      experimentUri = `experiment://${rawParts.slice(1).map(canonicalSegment).join("/")}`;
    }
  } else if (head === "evaluations") {
    section = "evaluations";
  } else if (head === "data") {
    section = "data";
    if (rawParts.length > 1) {
      const scheme = safeDecode(rawParts[1]);
      const rest = rawParts.slice(2).map(canonicalSegment).join("/");
      const isRooted = params.get("root") === "1";
      const at = params.get("at");
      dataUri = `${scheme}://${isRooted ? "/" : ""}${rest}${at ? `?at=${at}` : ""}`;
    }
  } else if (head === "runs" && rawParts.length > 1) {
    section = "audit";
    runId = safeDecode(rawParts[1]);
  } else if (head === "audit") {
    section = "audit";
  } else if (head === "systems") {
    section = "systems";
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
    experimentUri,
    compareUris,
    expTypeFilter: params.get("type") ?? "",
    expAppFilter: params.get("app") ?? "",
    dataUri,
    runId,
    evalTab: params.get("tab") ?? "leaderboard",
    evalExperiment: params.get("experiment") ?? "",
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
    if (!route.appUri) {
      crumbs.push({ label: "Apps" });
      return crumbs;
    }
    crumbs.push({ label: "Apps", path: "/apps" });
    const segs = route.appUri.replace(/^app:\/\//, "").split("/").map(safeDecode);
    const name = segs[segs.length - 1] || route.appUri;
    const scope = segs.slice(0, -1).join(" / ");
    if (scope) crumbs.push({ label: scope });
    crumbs.push({ label: name });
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
    crumbs.push({ label: "Evaluations" });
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
      crumbs.push(isLast ? { label } : { label, path: dataUriToPath(prefixUri) });
    });
    return crumbs;
  }

  if (route.section === "audit") {
    if (route.runId) {
      crumbs.push({ label: "Audit & Runs", path: "/audit" });
      crumbs.push({ label: route.runId });
      return crumbs;
    }
    crumbs.push({ label: "Audit & Runs" });
    return crumbs;
  }

  if (route.section === "systems") {
    crumbs.push({ label: "Systems" });
    return crumbs;
  }

  return crumbs;
}
