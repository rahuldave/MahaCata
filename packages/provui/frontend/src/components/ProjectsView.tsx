import { useCallback, useEffect, useRef, useState } from "react";
import {
  ApiError,
  deleteProject,
  deleteProjectApp,
  fetchProjectApps,
  fetchProjectRuns,
  fetchProjects,
  registerTourProjects,
  runTour,
  showProject,
  upsertProject,
  upsertProjectApp,
} from "../api";
import type { AppRunsResponse, ProjectAppRecord, ProjectShowResponse, ProjectsListResponse } from "../types";
import {
  appUriToPath,
  appsListPath,
  compareExpsPath,
  evalWorkbenchPath,
  expUriToPath,
  profileUriToPath,
  runPath,
  userAppUriToPath,
} from "../urlState";
import { HelpTip } from "./HelpTip";
import { LiveFeedPanel } from "./LiveFeedPanel";
import { RunLauncher } from "./RunLauncher";
import { ScopedAssetsPanel } from "./ScopedAssetsPanel";

interface ProjectsViewProps {
  appUri: string | null;
  initialAppTab?: string;
  appAssetSubpath?: string;
  initialKindFilter?: string;
  defaultOrg: string;
  defaultActor: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const APP_KINDS = ["all", "agent", "eval", "workflow", "service"] as const;
type AppDetailTab = "overview" | "apps" | "prompts" | "skills" | "answers";
const APP_DETAIL_TABS: readonly { id: AppDetailTab; label: string }[] = [
  { id: "overview", label: "Overview" },
  { id: "apps", label: "Apps" },
  { id: "prompts", label: "Prompts" },
  { id: "skills", label: "Skills" },
  { id: "answers", label: "Answers" },
];

function normalizeAppKind(raw?: string): (typeof APP_KINDS)[number] {
  if (raw === "agent" || raw === "eval" || raw === "workflow" || raw === "service") return raw;
  return "all";
}

function normalizeAppTab(raw?: string): AppDetailTab {
  if (raw === "apps" || raw === "prompts" || raw === "skills" || raw === "answers") return raw;
  return "overview";
}

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

export function ProjectsView({
  appUri,
  initialAppTab = "overview",
  appAssetSubpath = "",
  initialKindFilter = "",
  defaultOrg,
  defaultActor,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: ProjectsViewProps) {
  const [listData, setListData] = useState<ProjectsListResponse | null>(null);
  const [kindFilter, setKindFilter] = useState<(typeof APP_KINDS)[number]>(() => normalizeAppKind(initialKindFilter));
  const [appTab, setAppTab] = useState<AppDetailTab>(() => normalizeAppTab(initialAppTab));
  const [detail, setDetail] = useState<ProjectShowResponse | null>(null);
  const [runsData, setRunsData] = useState<AppRunsResponse | null>(null);
  const [projectApps, setProjectApps] = useState<ProjectAppRecord[]>([]);
  const [showNewAppForm, setShowNewAppForm] = useState(false);
  const [newAppUri, setNewAppUri] = useState("");
  const [newAppName, setNewAppName] = useState("");
  const [newAppDesc, setNewAppDesc] = useState("");
  const [newAppProfile, setNewAppProfile] = useState("");
  const [newAppSurfaces, setNewAppSurfaces] = useState("web");
  const [newAppEntrypoints, setNewAppEntrypoints] = useState("POST /api/v1/runs");
  const [newAppStatus, setNewAppStatus] = useState("draft");
  const [runsError, setRunsError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const detailSeqRef = useRef(0);
  const [notice, setNotice] = useState<string | null>(null);
  const [showCreateForm, setShowCreateForm] = useState(false);
  const [showEditForm, setShowEditForm] = useState(false);
  const [showLauncher, setShowLauncher] = useState(false);
  const [tourOnline, setTourOnline] = useState(false);
  const [tourJobId, setTourJobId] = useState<string | null>(null);
  const [runningTour, setRunningTour] = useState(false);
  const [registeringTours, setRegisteringTours] = useState(false);

  // Form state (shared by Create and Edit)
  const [uriForm, setUriForm] = useState(`project://${defaultOrg}/domain/dev/new-project`);
  const [kindForm, setKindForm] = useState<"agent" | "eval" | "workflow" | "service">("agent");
  const [descForm, setDescForm] = useState("");
  const [ownerForm, setOwnerForm] = useState("");
  const [defaultExpForm, setDefaultExpForm] = useState("");
  const [canaryExpsForm, setCanaryExpsForm] = useState("");
  const [expsForm, setExpsForm] = useState("");
  const [agentsForm, setAgentsForm] = useState("");
  const [entrypointForm, setEntrypointForm] = useState("");
  const [supportsOnlineForm, setSupportsOnlineForm] = useState(false);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Request failed.");
    },
    [onAuthExpired],
  );

  const loadList = useCallback(() => {
    setError(null);
    fetchProjects()
      .then((data) => setListData(data))
      .catch(handleApiError);
  }, [handleApiError]);

  const loadDetail = useCallback(
    (uri: string) => {
      const seq = ++detailSeqRef.current;
      setError(null);
      setRunsError(null);
      setNotice(null);
      setShowEditForm(false);
      Promise.allSettled([showProject(uri), fetchProjectRuns(uri), fetchProjectApps(uri)]).then(
        ([projRes, runsRes, pAppsRes]) => {
          if (detailSeqRef.current !== seq) return;
          if (projRes.status === "fulfilled") {
            const projVal = projRes.value;
            setDetail(projVal);
            setUriForm(projVal.project.uri);
            setKindForm(projVal.project.project.kind);
            setDescForm(projVal.project.project.description);
            setOwnerForm(projVal.project.project.owner);
            setDefaultExpForm(projVal.project.project.default_experiment || "");
            setCanaryExpsForm((projVal.project.project.canary_experiments ?? []).join("\n"));
            setExpsForm(projVal.project.project.experiments.join("\n"));
            setAgentsForm(projVal.project.project.agents.join("\n"));
            setEntrypointForm(projVal.project.project.entrypoint || "");
            setSupportsOnlineForm(Boolean(projVal.project.project.supports_online));
          } else {
            setDetail(null);
            handleApiError(projRes.reason);
          }
          if (runsRes.status === "fulfilled") {
            setRunsData(runsRes.value);
          } else {
            setRunsData(null);
            const reason = runsRes.reason;
            if (reason instanceof ApiError && reason.status === 401) {
              onAuthExpired();
              return;
            }
            setRunsError(reason instanceof Error ? reason.message : "Unable to load runs for this project.");
          }
          if (pAppsRes.status === "fulfilled") {
            setProjectApps(pAppsRes.value.apps);
          } else {
            setProjectApps([]);
          }
        },
      );
    },
    [handleApiError, onAuthExpired],
  );

  useEffect(() => {
    setKindFilter(normalizeAppKind(initialKindFilter));
  }, [initialKindFilter]);

  useEffect(() => {
    setAppTab(normalizeAppTab(initialAppTab));
  }, [initialAppTab]);

  useEffect(() => {
    setTourJobId(null);
    setShowLauncher(false);
    setTourOnline(false);
    if (appUri) {
      loadDetail(appUri);
    } else {
      setDetail(null);
      setRunsData(null);
      loadList();
    }
  }, [appUri, loadDetail, loadList]);

  async function handleRegisterTours() {
    setRegisteringTours(true);
    setError(null);
    setNotice(null);
    try {
      const res = await registerTourProjects();
      setNotice(`Registered ${res.count} built-in tutorial and tour projects in catalog config.`);
      loadList();
    } catch (err) {
      handleApiError(err);
    } finally {
      setRegisteringTours(false);
    }
  }

  async function handleSaveApp(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setNotice(null);
    try {
      const res = await upsertProject({
        uri: uriForm.trim(),
        kind: kindForm,
        description: descForm.trim(),
        owner: ownerForm.trim(),
        default_experiment: defaultExpForm.trim() || null,
        canary_experiments: canaryExpsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        experiments: expsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        agents: agentsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        entrypoint: entrypointForm.trim(),
        supports_online: supportsOnlineForm,
      });
      setNotice(`Saved ${res.project.uri}.`);
      setShowCreateForm(false);
      setShowEditForm(false);
      if (appUri && res.project.uri === appUri) {
        loadDetail(appUri);
      } else {
        onNavigate(appUriToPath(res.project.uri));
      }
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleDeleteApp(uri: string) {
    setError(null);
    try {
      await deleteProject(uri);
      onNavigate("/projects");
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleCreateProjectApp(e: React.FormEvent) {
    e.preventDefault();
    if (!detail) return;
    setError(null);
    setNotice(null);
    try {
      const res = await upsertProjectApp({
        app_uri: newAppUri.trim(),
        project_uri: detail.project.uri,
        name: newAppName.trim(),
        description: newAppDesc.trim(),
        owner: defaultActor,
        default_experiment: detail.project.project.default_experiment ?? null,
        profile_uri: newAppProfile.trim() || null,
        surfaces: newAppSurfaces
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean),
        entrypoints: newAppEntrypoints
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        status: newAppStatus,
      });
      setNotice(`Registered user-facing app ${res.app.app_uri}.`);
      setShowNewAppForm(false);
      const refreshed = await fetchProjectApps(detail.project.uri);
      setProjectApps(refreshed.apps);
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleDeleteProjectApp(appRecordUri: string) {
    if (!detail) return;
    setError(null);
    try {
      await deleteProjectApp(appRecordUri);
      setNotice(`Deleted ${appRecordUri}.`);
      const refreshed = await fetchProjectApps(detail.project.uri);
      setProjectApps(refreshed.apps);
    } catch (err) {
      handleApiError(err);
    }
  }

  const renderForm = (isEdit: boolean) => (
    <form
      onSubmit={(e) => void handleSaveApp(e)}
      className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs"
    >
      <div className="flex items-center justify-between">
        <h2 className="text-sm font-semibold text-white">{isEdit ? "Edit Project Config" : "Register Project"}</h2>
        <button
          type="button"
          onClick={() => (isEdit ? setShowEditForm(false) : setShowCreateForm(false))}
          className="text-slate-400 hover:text-white"
        >
          Cancel
        </button>
      </div>
      <input
        required
        disabled={isEdit}
        value={uriForm}
        onChange={(e) => setUriForm(e.target.value)}
        placeholder="project://org/domain/env/name"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white disabled:opacity-60"
      />
      <div className="grid grid-cols-2 gap-2">
        <select
          value={kindForm}
          onChange={(e) => setKindForm(e.target.value as "agent" | "eval" | "workflow" | "service")}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        >
          <option value="agent">agent</option>
          <option value="eval">eval</option>
          <option value="workflow">workflow</option>
          <option value="service">service</option>
        </select>
        <input
          value={ownerForm}
          onChange={(e) => setOwnerForm(e.target.value)}
          placeholder="Owner (team or email)"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        />
      </div>
      <input
        required
        value={descForm}
        onChange={(e) => setDescForm(e.target.value)}
        placeholder="Short description"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
      />
      <input
        value={defaultExpForm}
        onChange={(e) => setDefaultExpForm(e.target.value)}
        placeholder="Default experiment URI (production baseline)"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <textarea
        rows={2}
        value={canaryExpsForm}
        onChange={(e) => setCanaryExpsForm(e.target.value)}
        placeholder="Canary experiment URIs (one per line)"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <textarea
        rows={2}
        value={expsForm}
        onChange={(e) => setExpsForm(e.target.value)}
        placeholder="Linked eval or research experiment URIs (one per line)"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <textarea
        rows={2}
        value={agentsForm}
        onChange={(e) => setAgentsForm(e.target.value)}
        placeholder="Agent classes (one per line)"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <input
        value={entrypointForm}
        onChange={(e) => setEntrypointForm(e.target.value)}
        placeholder="Optional entrypoint path"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <label className="flex items-center gap-2 text-slate-300">
        <input
          type="checkbox"
          checked={supportsOnlineForm}
          onChange={(e) => setSupportsOnlineForm(e.target.checked)}
          className="rounded border-slate-600 bg-slate-950"
        />
        Supports live / online mode (<span className="font-mono">--online</span>)
      </label>
      <button type="submit" className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500">
        Save Project
      </button>
    </form>
  );

  async function handleRunTour(tourId: string, linkedAppUri?: string) {
    setRunningTour(true);
    setError(null);
    setNotice(null);
    try {
      const res = await runTour(tourId, tourOnline, linkedAppUri);
      setTourJobId(res.execution_id);
      setNotice(`Enqueued walkthrough execution ${res.execution_id}.`);
    } catch (err) {
      handleApiError(err);
    } finally {
      setRunningTour(false);
    }
  }

  // PROJECT DETAIL PAGE (/projects/{org}/{domain}/{env}/{name})
  if (appUri) {
    const manifest = detail?.project.project;
    const defaultExp = manifest?.default_experiment ?? null;
    const canaries = manifest?.canary_experiments ?? [];
    const linkedExps = manifest?.experiments ?? [];
    const recordedExps = runsData?.experiments ?? [];
    const tourMatch = manifest?.entrypoint?.match(/^tours\/([a-z0-9-]+)\/run\.sh$/);
    const tourId = tourMatch ? tourMatch[1] : null;
    const projUri = detail?.project.uri ?? appUri;
    const projCore = projUri.replace(/^(project|app):\/\//, "");

    return (
      <div className="space-y-6">
        {error && (
          <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}
        {notice && (
          <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
            {notice}
          </div>
        )}

        {detail && manifest && (
          <>
            <div className="flex flex-wrap items-start justify-between gap-4 rounded-xl border border-slate-800 bg-slate-900 p-6">
              <div className="space-y-1.5">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="rounded bg-indigo-950/80 px-2 py-0.5 text-xs font-medium text-indigo-300">
                    {manifest.kind}
                  </span>
                  {manifest.supports_online && (
                    <span className="rounded bg-emerald-950/70 px-2 py-0.5 text-xs text-emerald-300">--online</span>
                  )}
                  <span className="text-xs text-slate-500">
                    {detail.project.tenant ? `tenant: ${detail.project.tenant}` : "shared scope"}
                  </span>
                </div>
                <h1 className="text-2xl font-semibold text-white">{shortName(detail.project.uri)}</h1>
                <p className="text-sm text-slate-300">{manifest.description}</p>
                <p className="font-mono text-xs text-slate-400">
                  {detail.project.uri} &middot; owner: {manifest.owner || "—"} &middot; sha256:{" "}
                  {detail.project.sha256.slice(0, 12)}
                </p>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                {tourId && (
                  <>
                    {manifest.supports_online && (
                      <label className="flex items-center gap-1.5 text-xs text-slate-300">
                        <input
                          type="checkbox"
                          checked={tourOnline}
                          onChange={(e) => setTourOnline(e.target.checked)}
                        />
                        --online
                      </label>
                    )}
                    <button
                      type="button"
                      disabled={runningTour}
                      onClick={() => void handleRunTour(tourId, detail.project.uri)}
                      className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
                    >
                      {runningTour ? "Starting..." : "Run Walkthrough"}
                    </button>
                  </>
                )}
                <button
                  type="button"
                  onClick={() => setShowLauncher((v) => !v)}
                  className="rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
                >
                  {showLauncher ? "Hide Launcher" : "Launch Run"}
                </button>
                <button
                  type="button"
                  onClick={() => setShowEditForm((v) => !v)}
                  className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs font-medium text-slate-200 hover:border-indigo-500"
                >
                  {showEditForm ? "Close Editor" : "Edit Config"}
                </button>
                <button
                  type="button"
                  onClick={() => void handleDeleteApp(detail.project.uri)}
                  className="rounded-lg border border-rose-800/80 px-3 py-1.5 text-xs font-medium text-rose-300 hover:bg-rose-950"
                >
                  Delete
                </button>
              </div>
            </div>

            {showLauncher && (
              <RunLauncher
                initial={{
                  project: detail.project.uri.startsWith("project://") ? detail.project.uri : undefined,
                  app: detail.project.uri.startsWith("app://") ? detail.project.uri : undefined,
                  experiment: defaultExp ?? undefined,
                  agentName: manifest.agents[0]?.split("/").pop() || shortName(detail.project.uri),
                }}
                defaultOrg={defaultOrg}
                defaultActor={defaultActor}
                onNavigate={onNavigate}
                onAuthExpired={onAuthExpired}
                onClose={() => setShowLauncher(false)}
              />
            )}

            {tourJobId && (
              <LiveFeedPanel
                title={`Walkthrough Execution ${tourJobId}`}
                streamUrl={`/api/v1/executions/${encodeURIComponent(tourJobId)}/events`}
                jobId={tourJobId}
                onNavigate={onNavigate}
                onAuthExpired={onAuthExpired}
                onClose={() => setTourJobId(null)}
              />
            )}

            {showEditForm && renderForm(true)}

            {/* Project-scoped section tabs: Overview | Apps | Prompts | Skills | Answers */}
            <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
              {APP_DETAIL_TABS.map((t) => (
                <button
                  key={t.id}
                  role="tab"
                  aria-selected={appTab === t.id}
                  type="button"
                  onClick={() => {
                    setAppTab(t.id);
                    onNavigate(appUriToPath(detail.project.uri, t.id));
                  }}
                  className={`rounded-lg px-3.5 py-1.5 font-medium transition ${
                    appTab === t.id
                      ? "bg-indigo-600 text-white"
                      : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                  }`}
                >
                  {t.label}
                  {t.id === "apps" ? ` (${projectApps.length})` : ""}
                </button>
              ))}
            </div>

            {appTab === "apps" && (
              <section className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div>
                    <h2 className="text-sm font-semibold text-white">
                      User-Facing Apps ({projectApps.length})
                    </h2>
                    <p className="mt-1 text-slate-400">
                      Each app is an API-driven instantiation of this project bound to a cataloged{" "}
                      <span className="font-mono text-indigo-300">profile://</span> contract (inversion of control:
                      external entry UIs call MahaCata API entrypoints under the profile).
                    </p>
                  </div>
                  <button
                    type="button"
                    onClick={() => {
                      setNewAppUri(`app://${projCore}/web-entry`);
                      setNewAppName("");
                      setNewAppDesc("");
                      setNewAppProfile("");
                      setShowNewAppForm((v) => !v);
                    }}
                    className="rounded-lg bg-indigo-600 px-3 py-1.5 font-medium text-white hover:bg-indigo-500"
                  >
                    {showNewAppForm ? "Close Form" : "+ Register App"}
                  </button>
                </div>

                {showNewAppForm && (
                  <form
                    onSubmit={(e) => void handleCreateProjectApp(e)}
                    className="space-y-2.5 rounded-lg border border-slate-800 bg-slate-950 p-4"
                  >
                    <input
                      required
                      value={newAppUri}
                      onChange={(e) => setNewAppUri(e.target.value)}
                      placeholder={`app://${projCore}/web-entry`}
                      className="w-full rounded border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-white"
                    />
                    <div className="grid gap-2 sm:grid-cols-2">
                      <input
                        required
                        value={newAppName}
                        onChange={(e) => setNewAppName(e.target.value)}
                        placeholder="Display name"
                        className="rounded border border-slate-700 bg-slate-900 px-3 py-1.5 text-white"
                      />
                      <select
                        value={newAppStatus}
                        onChange={(e) => setNewAppStatus(e.target.value)}
                        className="rounded border border-slate-700 bg-slate-900 px-3 py-1.5 text-white"
                      >
                        <option value="draft">draft</option>
                        <option value="active">active</option>
                        <option value="paused">paused</option>
                        <option value="retired">retired</option>
                      </select>
                    </div>
                    <input
                      value={newAppDesc}
                      onChange={(e) => setNewAppDesc(e.target.value)}
                      placeholder="Short description"
                      className="w-full rounded border border-slate-700 bg-slate-900 px-3 py-1.5 text-white"
                    />
                    <input
                      value={newAppProfile}
                      onChange={(e) => setNewAppProfile(e.target.value)}
                      placeholder="Optional profile://org/domain/env/name"
                      className="w-full rounded border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-white"
                    />
                    <div className="grid gap-2 sm:grid-cols-2">
                      <input
                        value={newAppSurfaces}
                        onChange={(e) => setNewAppSurfaces(e.target.value)}
                        placeholder="Surfaces (comma-separated, e.g. web, api)"
                        className="rounded border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-white"
                      />
                      <input
                        value={newAppEntrypoints}
                        onChange={(e) => setNewAppEntrypoints(e.target.value)}
                        placeholder="Entrypoints (e.g. POST /api/v1/runs)"
                        className="rounded border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-white"
                      />
                    </div>
                    <button
                      type="submit"
                      className="rounded-lg bg-emerald-600 px-3.5 py-1.5 font-medium text-white hover:bg-emerald-500"
                    >
                      Save App Record
                    </button>
                  </form>
                )}

                {projectApps.length === 0 ? (
                  <p className="text-slate-500">
                    No user-facing apps registered under this project yet. The database table (
                    <span className="font-mono">provevi_apps</span>) is ready when you bind entry UIs and profiles.
                  </p>
                ) : (
                  <div className="space-y-2">
                    {projectApps.map((a) => (
                      <div
                        key={a.app_uri}
                        className="flex flex-wrap items-start justify-between gap-3 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                      >
                        <div className="space-y-1">
                          <div className="flex items-center gap-2">
                            <button
                              type="button"
                              onClick={() => onNavigate(userAppUriToPath(a.app_uri))}
                              className="font-semibold text-white hover:text-indigo-300 hover:underline"
                            >
                              {a.name}
                            </button>
                            <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">
                              {a.status}
                            </span>
                          </div>
                          <button
                            type="button"
                            onClick={() => onNavigate(userAppUriToPath(a.app_uri))}
                            className="block font-mono text-[11px] text-indigo-300 hover:underline"
                          >
                            {a.app_uri}
                          </button>
                          {a.description && <p className="text-slate-300">{a.description}</p>}
                          <p className="font-mono text-[11px] text-slate-400">
                            profile:{" "}
                            {a.profile_uri ? (
                              <button
                                type="button"
                                onClick={() => onNavigate(profileUriToPath(a.profile_uri!))}
                                className="text-emerald-300 hover:underline"
                              >
                                {a.profile_uri}
                              </button>
                            ) : (
                              "—"
                            )}{" "}
                            &middot; surfaces: {a.surfaces.length ? a.surfaces.join(", ") : "—"} &middot; entrypoints:{" "}
                            {a.entrypoints.length ? a.entrypoints.join(", ") : "—"}
                          </p>
                        </div>
                        <div className="flex items-center gap-2">
                          <button
                            type="button"
                            onClick={() => onNavigate(userAppUriToPath(a.app_uri))}
                            className="rounded border border-indigo-700/80 px-2.5 py-1 text-[11px] text-indigo-200 hover:bg-indigo-950"
                          >
                            Inspect &rarr;
                          </button>
                          <button
                            type="button"
                            onClick={() => void handleDeleteProjectApp(a.app_uri)}
                            className="rounded border border-rose-800/80 px-2.5 py-1 text-[11px] text-rose-300 hover:bg-rose-950"
                          >
                            Remove
                          </button>
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </section>
            )}

            {(appTab === "prompts" || appTab === "skills" || appTab === "answers") && (
              <ScopedAssetsPanel
                assetKind={appTab}
                scopeKind="project"
                scopeUri={detail.project.uri}
                subpath={appAssetSubpath}
                searchQuery={searchQuery}
                onSelectSubpath={(nextSub) => onNavigate(appUriToPath(detail.project.uri, appTab, nextSub))}
                onNavigate={onNavigate}
                onAuthExpired={onAuthExpired}
              />
            )}

            {/* Deployments & Experiments */}
            {appTab === "overview" && (
              <>
            <div className="grid gap-4 lg:grid-cols-2">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">
                  Production &amp; Canary Deployments
                  <HelpTip
                    title="Default & Canary Experiments"
                    body="A Project's default_experiment receives baseline runs when no experiment is passed. Canary experiments receive new prompt/model rollouts for side-by-side comparison."
                    uri="experiment://org/domain/env/project/exp_name"
                    docPath="nouns-and-uris.html"
                  />
                </h2>
                <div className="mt-3 space-y-3 text-xs">
                  <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                    <p className="font-medium text-slate-400">Default Experiment (Baseline)</p>
                    {defaultExp ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(expUriToPath(defaultExp))}
                        className="mt-1 block break-all text-left font-mono text-indigo-300 hover:underline"
                      >
                        {defaultExp}
                      </button>
                    ) : (
                      <p className="mt-1 text-slate-500">None configured</p>
                    )}
                  </div>

                  <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                    <p className="font-medium text-slate-400">Canary Experiments ({canaries.length})</p>
                    {canaries.length === 0 ? (
                      <p className="mt-1 text-slate-500">No active canaries</p>
                    ) : (
                      <ul className="mt-1.5 space-y-2">
                        {canaries.map((cUri) => (
                          <li key={cUri} className="flex flex-wrap items-center justify-between gap-2">
                            <button
                              type="button"
                              onClick={() => onNavigate(expUriToPath(cUri))}
                              className="break-all text-left font-mono text-amber-300 hover:underline"
                            >
                              {cUri}
                            </button>
                            {defaultExp && (
                              <button
                                type="button"
                                onClick={() => onNavigate(compareExpsPath([defaultExp, cUri]))}
                                className="rounded border border-indigo-700 bg-indigo-950/60 px-2 py-0.5 text-[11px] font-medium text-indigo-200 hover:bg-indigo-900"
                              >
                                Compare vs. Baseline
                              </button>
                            )}
                          </li>
                        ))}
                      </ul>
                    )}
                  </div>
                </div>
              </section>

              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">
                  Experiments &amp; Entrypoint
                  <HelpTip
                    title="Project Experiments"
                    body="Every experiment belongs to a Project. Open any experiment to diff manifest versions, compare across experiments, or launch the Evaluation Workbench."
                    docPath="nouns-and-uris.html"
                  />
                </h2>
                <div className="mt-3 space-y-3 text-xs">
                  <div>
                    <p className="font-medium text-slate-400">Recorded Experiments in Evidence Store ({recordedExps.length})</p>
                    {recordedExps.length === 0 ? (
                      <p className="mt-1 text-slate-500">No runs recorded under this project&apos;s experiments yet.</p>
                    ) : (
                      <ul className="mt-1.5 space-y-1.5">
                        {recordedExps.map((exp) => (
                          <li
                            key={exp.uri}
                            className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2"
                          >
                            <button
                              type="button"
                              onClick={() => onNavigate(expUriToPath(exp.uri))}
                              className="font-mono text-indigo-300 hover:underline"
                            >
                              {shortName(exp.uri)}
                            </button>
                            <div className="flex items-center gap-2 text-[11px] text-slate-400">
                              {exp.type && (
                                <span className="rounded bg-slate-800 px-1.5 py-0.5 text-slate-200">{exp.type}</span>
                              )}
                              <span>{exp.runs} run{exp.runs === 1 ? "" : "s"}</span>
                              <button
                                type="button"
                                onClick={() => onNavigate(evalWorkbenchPath(exp.uri, "info"))}
                                className="rounded border border-indigo-800 bg-indigo-950/60 px-2 py-0.5 text-indigo-300 hover:bg-indigo-900"
                              >
                                Workbench
                              </button>
                            </div>
                          </li>
                        ))}
                      </ul>
                    )}
                  </div>
                  {linkedExps.length > 0 && (
                    <div>
                      <p className="font-medium text-slate-400">Configured Eval / Research Links</p>
                      <div className="mt-1 flex flex-wrap gap-1.5">
                        {linkedExps.map((eUri) => (
                          <button
                            key={eUri}
                            type="button"
                            onClick={() => onNavigate(expUriToPath(eUri))}
                            className="rounded border border-slate-700 bg-slate-950 px-2 py-1 font-mono text-[11px] text-slate-300 hover:border-indigo-500"
                          >
                            {shortName(eUri)}
                          </button>
                        ))}
                      </div>
                    </div>
                  )}
                  {manifest.entrypoint && (
                    <p className="font-mono text-[11px] text-slate-400">entrypoint: {manifest.entrypoint}</p>
                  )}
                </div>
              </section>
            </div>

            {/* Runs of this App */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="flex items-center justify-between">
                <h2 className="text-sm font-semibold text-white">Runs ({runsData?.runs.length ?? 0})</h2>
                {recordedExps.length >= 2 && (
                  <button
                    type="button"
                    onClick={() => onNavigate(compareExpsPath(recordedExps.map((e) => e.uri)))}
                    className="rounded-lg border border-indigo-700 bg-indigo-950/60 px-3 py-1 text-xs font-medium text-indigo-200 hover:bg-indigo-900"
                  >
                    Compare All App Experiments
                  </button>
                )}
              </div>
              {runsError ? (
                <p className="mt-3 rounded-lg border border-amber-800/70 bg-amber-950/40 px-3 py-2 text-xs text-amber-200">
                  Runs unavailable: {runsError}
                </p>
              ) : (runsData?.runs.length ?? 0) === 0 ? (
                <p className="mt-3 text-xs text-slate-500">No runs recorded for this application yet.</p>
              ) : (
                <div className="mt-3 overflow-x-auto">
                  <table className="w-full text-left text-xs">
                    <thead>
                      <tr className="border-b border-slate-800 text-slate-400">
                        <th className="py-2 pr-3 font-medium">Run ID</th>
                        <th className="px-2 py-2 font-medium">Status</th>
                        <th className="px-2 py-2 font-medium">Experiment</th>
                        <th className="px-2 py-2 font-medium">Model</th>
                        <th className="px-2 py-2 font-medium">Started</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/70">
                      {(runsData?.runs ?? []).map((r) => (
                        <tr key={r.run_id}>
                          <td className="py-2 pr-3 font-mono">
                            <button
                              type="button"
                              onClick={() => onNavigate(runPath(r.run_id))}
                              className="text-indigo-300 hover:underline"
                            >
                              {r.run_id}
                            </button>
                          </td>
                          <td className="px-2 py-2">
                            <span
                              className={`rounded px-1.5 py-0.5 text-[11px] ${
                                r.status === "completed"
                                  ? "bg-emerald-950/80 text-emerald-300"
                                  : "bg-rose-950/80 text-rose-300"
                              }`}
                            >
                              {r.status}
                            </span>
                          </td>
                          <td className="px-2 py-2 font-mono text-slate-300">
                            {r.experiment_id ? (
                              <button
                                type="button"
                                onClick={() => onNavigate(expUriToPath(`experiment://${r.experiment_id}`))}
                                className="hover:text-indigo-300 hover:underline"
                              >
                                {shortName(r.experiment_id)}
                              </button>
                            ) : (
                              "—"
                            )}
                          </td>
                          <td className="px-2 py-2 font-mono text-slate-400">{r.model || "—"}</td>
                          <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{r.started_at || "—"}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
              </>
            )}
          </>
        )}
      </div>
    );
  }

  // PROJECTS INDEX (/projects)
  const q = searchQuery.trim().toLowerCase();
  const visibleApps = (listData?.projects ?? []).filter((a) => {
    if (kindFilter !== "all" && a.project.kind !== kindFilter) return false;
    if (!q) return true;
    return (
      a.uri.toLowerCase().includes(q) ||
      a.project.description.toLowerCase().includes(q) ||
      a.project.owner.toLowerCase().includes(q)
    );
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Projects</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Projects ({visibleApps.length})
            <HelpTip
              title="Projects"
              body="A 4-segment top-level workspace stored in provcat projects config (YAML or etcd). Each Project owns baseline, canary, and evaluation experiments, user-facing Apps, and project-scoped prompts, skills, and answers."
              uri="project://org/domain/env/project"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Stored in catalog configuration (YAML or etcd). Click any project to inspect its baseline, canaries,
            experiments, user-facing apps, scoped prompts/skills/answers, and runs.
          </p>
        </div>
        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            disabled={registeringTours}
            onClick={() => void handleRegisterTours()}
            className="rounded-lg border border-indigo-700 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900 disabled:opacity-50"
          >
            {registeringTours ? "Registering..." : "Register Built-in Tours"}
          </button>
          <button
            type="button"
            onClick={() => {
              setUriForm(`project://${defaultOrg}/domain/dev/new-project`);
              setDescForm("");
              setOwnerForm("");
              setDefaultExpForm("");
              setCanaryExpsForm("");
              setExpsForm("");
              setAgentsForm("");
              setEntrypointForm("");
              setSupportsOnlineForm(false);
              setShowCreateForm((v) => !v);
            }}
            className="rounded-lg bg-indigo-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
          >
            {showCreateForm ? "Close Form" : "+ Register Project"}
          </button>
        </div>
      </div>

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}
      {notice && (
        <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
          {notice}
        </div>
      )}

      {showCreateForm && renderForm(false)}

      <div className="flex flex-wrap gap-1.5">
        {APP_KINDS.map((k) => (
          <button
            key={k}
            type="button"
            onClick={() => {
              setKindFilter(k);
              onNavigate(appsListPath(k));
            }}
            className={`rounded-lg px-3 py-1 text-xs font-medium capitalize transition ${
              kindFilter === k
                ? "bg-indigo-600 text-white"
                : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
            }`}
          >
            {k}
          </button>
        ))}
      </div>

      <div className="grid gap-4 md:grid-cols-2">
        {visibleApps.map((item) => (
          <button
            key={item.uri}
            type="button"
            onClick={() => onNavigate(appUriToPath(item.uri))}
            className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
          >
            <div>
              <div className="flex items-start justify-between gap-2">
                <h2 className="text-base font-semibold text-white">{shortName(item.uri)}</h2>
                <div className="flex shrink-0 gap-1.5">
                  {item.project.canary_experiments.length > 0 && (
                    <span className="rounded bg-amber-950/70 px-2 py-0.5 text-[11px] text-amber-300">
                      {item.project.canary_experiments.length} canary
                    </span>
                  )}
                  <span className="rounded bg-slate-800 px-2 py-0.5 text-[11px] text-slate-300">
                    {item.project.kind}
                  </span>
                </div>
              </div>
              <p className="mt-1.5 text-xs text-slate-300">{item.project.description}</p>
            </div>
            <div className="mt-4 space-y-1 border-t border-slate-800/80 pt-3 font-mono text-[11px] text-slate-400">
              <p className="truncate">{item.uri}</p>
              {item.project.default_experiment && (
                <p className="truncate text-indigo-300/90">baseline: {shortName(item.project.default_experiment)}</p>
              )}
            </div>
          </button>
        ))}
        {visibleApps.length === 0 && (
          <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400 md:col-span-2">
            No projects match the active filter.
          </p>
        )}
      </div>
    </div>
  );
}
