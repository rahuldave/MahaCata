import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import {
  ApiError,
  createRun,
  deleteProjectApp,
  fetchProjectApps,
  fetchProjects,
  showProjectApp,
  upsertProjectApp,
} from "../api";
import type { ProjectAppRecord, ProjectAppShowResponse, ProjectRecord } from "../types";
import { appUriToPath, expUriToPath, profileUriToPath, runPath, userAppUriToPath } from "../urlState";
import { HelpTip } from "./HelpTip";
import { LiveFeedPanel } from "./LiveFeedPanel";
import { UiDocRenderer } from "./UiDocRenderer";

interface AppsViewProps {
  appUri: string | null;
  initialTab: string;
  initialProject: string;
  initialStatus: string;
  initialSurface: string;
  defaultOrg: string;
  defaultActor?: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const APP_STATUSES = ["draft", "active", "paused", "retired"] as const;
const SURFACES = ["react_app", "reviewer_workbench", "api", "batch", "hitl_console", "cli", "web"] as const;

function deriveProjectFromAppUri(rawAppUri: string): string | null {
  const clean = rawAppUri.split("?", 1)[0].trim().replace(/\/+$/, "");
  if (!clean.startsWith("app://")) return null;
  const parts = clean.slice("app://".length).split("/").filter(Boolean);
  if (parts.length !== 5) return null;
  return `project://${parts.slice(0, 4).join("/")}`;
}

function statusBadge(status: string): string {
  switch (status) {
    case "active":
      return "bg-emerald-950/80 text-emerald-300";
    case "paused":
      return "bg-amber-950/80 text-amber-300";
    case "retired":
      return "bg-slate-800 text-slate-400";
    default:
      return "bg-indigo-950/80 text-indigo-300";
  }
}

export function AppsView({
  appUri,
  initialTab,
  initialProject,
  initialStatus,
  initialSurface,
  defaultOrg,
  defaultActor = "",
  searchQuery,
  onNavigate,
  onAuthExpired,
}: AppsViewProps) {
  const [apps, setApps] = useState<ProjectAppRecord[]>([]);
  const [projects, setProjects] = useState<ProjectRecord[]>([]);
  const [detail, setDetail] = useState<ProjectAppShowResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [projectFilter, setProjectFilter] = useState(initialProject);
  const [statusFilter, setStatusFilter] = useState(initialStatus);
  const [surfaceFilter, setSurfaceFilter] = useState(initialSurface);
  const [activeTab, setActiveTab] = useState(initialTab || "overview");
  const [showForm, setShowForm] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState(false);

  // Create / Edit form
  const [formAppUri, setFormAppUri] = useState(`app://${defaultOrg}/risk/dev/credit-qa/portal`);
  const [formProjectUri, setFormProjectUri] = useState(`project://${defaultOrg}/risk/dev/credit-qa`);
  const [formName, setFormName] = useState("");
  const [formDesc, setFormDesc] = useState("");
  const [formOwner, setFormOwner] = useState("");
  const [formProfileUri, setFormProfileUri] = useState("");
  const [formProfilePin, setFormProfilePin] = useState("");
  const [formDefaultExp, setFormDefaultExp] = useState("");
  const [formCanaryExps, setFormCanaryExps] = useState("");
  const [formLinkedExps, setFormLinkedExps] = useState("");
  const [formSurfaces, setFormSurfaces] = useState("react_app, api");
  const [formEntrypoints, setFormEntrypoints] = useState("POST /api/v1/runs");
  const [formStatus, setFormStatus] = useState("draft");
  const [formInputSchema, setFormInputSchema] = useState("");
  const [formUiDoc, setFormUiDoc] = useState("");
  const [saving, setSaving] = useState(false);

  // App start-form launch state
  const [launchModel, setLaunchModel] = useState("gpt-4o-mini");
  const [launchBackend, setLaunchBackend] = useState("litellm");
  const [launchMockResponse, setLaunchMockResponse] = useState("");
  const [launching, setLaunching] = useState(false);
  const [launchedExecId, setLaunchedExecId] = useState<string | null>(null);
  const [showLaunchOpts, setShowLaunchOpts] = useState(false);
  const listSeqRef = useRef(0);
  const detailSeqRef = useRef(0);

  useEffect(() => {
    setActiveTab(initialTab || "overview");
  }, [initialTab]);

  useEffect(() => {
    setProjectFilter(initialProject);
    setStatusFilter(initialStatus);
    setSurfaceFilter(initialSurface);
  }, [initialProject, initialStatus, initialSurface]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load apps.");
    },
    [onAuthExpired],
  );

  const loadList = useCallback(async () => {
    const seq = ++listSeqRef.current;
    setLoading(true);
    setError(null);
    try {
      const [appsRes, projRes] = await Promise.all([
        fetchProjectApps(projectFilter || undefined, statusFilter || undefined),
        fetchProjects().catch(() => ({ configured: true, projects: [] as ProjectRecord[], grant_id: "" })),
      ]);
      if (listSeqRef.current !== seq) return;
      setApps(appsRes.apps);
      setProjects(projRes.projects);
    } catch (err) {
      if (listSeqRef.current !== seq) return;
      handleApiError(err);
    } finally {
      if (listSeqRef.current === seq) {
        setLoading(false);
      }
    }
  }, [projectFilter, statusFilter, handleApiError]);

  const loadDetail = useCallback(async () => {
    if (!appUri) return;
    const seq = ++detailSeqRef.current;
    setLoading(true);
    setError(null);
    setDetail(null);
    setConfirmDelete(false);
    try {
      const res = await showProjectApp(appUri);
      if (detailSeqRef.current !== seq) return;
      setDetail(res);
      setFormAppUri(res.app.app_uri);
      setFormProjectUri(res.app.project_uri);
      setFormName(res.app.name);
      setFormDesc(res.app.description);
      setFormOwner(res.app.owner);
      setFormProfileUri(res.app.profile_uri ?? "");
      setFormProfilePin(res.app.profile_pin ?? "");
      setFormDefaultExp(res.app.default_experiment ?? "");
      setFormCanaryExps((res.app.canary_experiments ?? []).join("\n"));
      setFormLinkedExps((res.app.experiments ?? []).join("\n"));
      setFormSurfaces(res.app.surfaces.join(", "));
      setFormEntrypoints(res.app.entrypoints.join("\n"));
      setFormStatus(res.app.status);
      setFormInputSchema(res.app.input_schema ? JSON.stringify(res.app.input_schema, null, 2) : "");
      setFormUiDoc(res.app.ui_doc ?? "");
      setLaunchedExecId(null);
      setLaunching(false);
    } catch (err) {
      if (detailSeqRef.current !== seq) return;
      setDetail(null);
      handleApiError(err);
    } finally {
      if (detailSeqRef.current === seq) {
        setLoading(false);
      }
    }
  }, [appUri, handleApiError]);

  const resetCreateForm = useCallback(() => {
    setFormAppUri(`app://${defaultOrg}/risk/dev/credit-qa/portal`);
    setFormProjectUri(`project://${defaultOrg}/risk/dev/credit-qa`);
    setFormName("");
    setFormDesc("");
    setFormOwner("");
    setFormProfileUri("");
    setFormProfilePin("");
    setFormDefaultExp("");
    setFormCanaryExps("");
    setFormLinkedExps("");
    setFormSurfaces("react_app, api");
    setFormEntrypoints("POST /api/v1/runs");
    setFormStatus("draft");
    setFormInputSchema("");
    setFormUiDoc("");
  }, [defaultOrg]);

  useEffect(() => {
    if (appUri) {
      setShowForm(false);
      setConfirmDelete(false);
      void loadDetail();
    } else {
      setDetail(null);
      setShowForm(false);
      setConfirmDelete(false);
      resetCreateForm();
      void loadList();
    }
  }, [appUri, loadDetail, loadList, resetCreateForm]);

  const handleSave = async (e: FormEvent, isCreate: boolean) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      const targetAppUri = isCreate ? formAppUri.trim() : (appUri ?? formAppUri.trim());
      const derivedProj = deriveProjectFromAppUri(targetAppUri);
      let parsedInputSchema: Record<string, unknown> | null = null;
      if (formInputSchema.trim()) {
        const parsed = JSON.parse(formInputSchema) as unknown;
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          throw new Error("Input schema must be a JSON object.");
        }
        parsedInputSchema = parsed as Record<string, unknown>;
      }
      const res = await upsertProjectApp({
        app_uri: targetAppUri,
        project_uri: derivedProj ?? formProjectUri.trim(),
        name: formName.trim(),
        description: formDesc.trim(),
        owner: formOwner.trim(),
        default_experiment: formDefaultExp.trim() || null,
        canary_experiments: formCanaryExps
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        experiments: formLinkedExps
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        profile_uri: formProfileUri.trim() || null,
        profile_pin: formProfilePin.trim() || null,
        surfaces: formSurfaces
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean),
        entrypoints: formEntrypoints
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        status: formStatus,
        input_schema: parsedInputSchema,
        ui_doc: formUiDoc.trim() ? formUiDoc : null,
      });
      setNotice(`Saved app ${res.app.app_uri}`);
      setShowForm(false);
      if (isCreate) {
        onNavigate(userAppUriToPath(res.app.app_uri));
      } else {
        await loadDetail();
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  const handleUpdatePin = async (latestPin: string) => {
    if (!detail) return;
    setSaving(true);
    setError(null);
    try {
      await upsertProjectApp({
        app_uri: detail.app.app_uri,
        project_uri: detail.app.project_uri,
        name: detail.app.name,
        description: detail.app.description,
        owner: detail.app.owner,
        default_experiment: detail.app.default_experiment ?? null,
        canary_experiments: detail.app.canary_experiments ?? [],
        experiments: detail.app.experiments ?? [],
        profile_uri: detail.app.profile_uri,
        profile_pin: latestPin,
        surfaces: detail.app.surfaces,
        entrypoints: detail.app.entrypoints,
        status: detail.app.status,
        input_schema: detail.app.input_schema ?? null,
        ui_doc: detail.app.ui_doc ?? null,
      });
      setNotice(`Updated profile pin to ${latestPin}`);
      await loadDetail();
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  const handleLaunchFromForm = async (formValues: Record<string, unknown>) => {
    if (!detail) return;
    const app = detail.app;
    const reqSeq = detailSeqRef.current;
    setLaunching(true);
    setError(null);
    setNotice(null);
    try {
      const cleanUri = app.app_uri.split("?", 1)[0].replace(/^app:\/\//, "");
      const [uriOrg, uriDomain, uriEnv] = cleanUri.split("/");
      const resolvedSurface =
        Array.isArray(app.surfaces) && app.surfaces.length > 0
          ? app.surfaces.includes("web")
            ? "web"
            : app.surfaces[0]
          : "web";
      const res = await createRun({
        run: {
          org: uriOrg || defaultOrg,
          domain: uriDomain || "default",
          env: uriEnv || "dev",
          actor: defaultActor || app.owner || "user",
        },
        agent: {
          name: app.name,
          backend: launchBackend.trim() || "litellm",
          model: launchModel.trim() || "gpt-4o-mini",
          prompt: JSON.stringify(formValues),
          stream: true,
        },
        project: app.project_uri,
        app: app.app_uri,
        experiment: app.default_experiment ?? null,
        profile_pin: app.profile_pin ?? null,
        surface: resolvedSurface,
        mock_response: launchMockResponse.trim() || null,
        live_level: "usage",
      });
      if (detailSeqRef.current !== reqSeq) return;
      if (res.execution_id) {
        setLaunchedExecId(res.execution_id);
        setNotice(`Started run execution ${res.execution_id} from ${app.name} start form.`);
      }
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (detailSeqRef.current !== reqSeq) return;
      handleApiError(err);
    } finally {
      if (detailSeqRef.current === reqSeq) setLaunching(false);
    }
  };

  const handleDelete = async () => {
    if (!appUri) return;
    setSaving(true);
    setError(null);
    try {
      await deleteProjectApp(appUri);
      onNavigate("/apps");
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  const renderForm = (isCreate: boolean) => (
    <form
      onSubmit={(e) => void handleSave(e, isCreate)}
      className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs"
    >
      <h2 className="text-sm font-semibold text-white">{isCreate ? "Register User-Facing App" : "Edit App"}</h2>
      <div className="grid gap-3 sm:grid-cols-2">
        <label className="space-y-1">
          <span className="text-slate-400">App URI (5 segments)</span>
          <input
            required
            disabled={!isCreate}
            value={formAppUri}
            onChange={(e) => {
              const next = e.target.value;
              setFormAppUri(next);
              const derived = deriveProjectFromAppUri(next);
              if (derived) setFormProjectUri(derived);
            }}
            placeholder={`app://${defaultOrg}/risk/dev/credit-qa/portal`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white disabled:opacity-60"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Owning Project URI (derived from App URI)</span>
          <input
            required
            disabled={!isCreate}
            value={formProjectUri}
            onChange={(e) => setFormProjectUri(e.target.value)}
            placeholder={`project://${defaultOrg}/risk/dev/credit-qa`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white disabled:opacity-60"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Display Name</span>
          <input
            required
            value={formName}
            onChange={(e) => setFormName(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Lifecycle Status</span>
          <select
            value={formStatus}
            onChange={(e) => setFormStatus(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
          >
            {APP_STATUSES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </label>
        <label className="space-y-1 sm:col-span-2">
          <span className="text-slate-400">Description</span>
          <input
            value={formDesc}
            onChange={(e) => setFormDesc(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Bound Profile URI (optional)</span>
          <input
            value={formProfileUri}
            onChange={(e) => setFormProfileUri(e.target.value)}
            placeholder={`profile://${defaultOrg}/risk/dev/revenue-portal`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Bound Profile Pin (optional)</span>
          <input
            value={formProfilePin}
            onChange={(e) => setFormProfilePin(e.target.value)}
            placeholder="profile://...?at=commit:..."
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Surfaces (comma-separated)</span>
          <input
            value={formSurfaces}
            onChange={(e) => setFormSurfaces(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Owner</span>
          <input
            value={formOwner}
            onChange={(e) => setFormOwner(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
          />
        </label>
        <label className="space-y-1 sm:col-span-2">
          <span className="text-slate-400">Default Experiment URI (optional, inside owning project)</span>
          <input
            value={formDefaultExp}
            onChange={(e) => setFormDefaultExp(e.target.value)}
            placeholder={`experiment://${defaultOrg}/risk/dev/credit-qa/baseline`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Canary Experiments (one per line)</span>
          <textarea
            rows={2}
            value={formCanaryExps}
            onChange={(e) => setFormCanaryExps(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
          />
        </label>
        <label className="space-y-1">
          <span className="text-slate-400">Linked Experiments (one per line)</span>
          <textarea
            rows={2}
            value={formLinkedExps}
            onChange={(e) => setFormLinkedExps(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
          />
        </label>
        <label className="space-y-1 sm:col-span-2">
          <span className="text-slate-400">Entrypoints (one per line)</span>
          <textarea
            rows={2}
            value={formEntrypoints}
            onChange={(e) => setFormEntrypoints(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
          />
        </label>
        <label className="space-y-1 sm:col-span-2">
          <span className="text-slate-400">Start Form Input Schema (optional JSON Schema object)</span>
          <textarea
            rows={4}
            value={formInputSchema}
            onChange={(e) => setFormInputSchema(e.target.value)}
            placeholder='{"type":"object","properties":{"question":{"type":"string","title":"Question"}},"required":["question"]}'
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white placeholder-slate-600"
          />
        </label>
        <label className="space-y-1 sm:col-span-2">
          <span className="text-slate-400">Start Form UI Document (optional declarative ui_doc Markdown)</span>
          <textarea
            rows={4}
            value={formUiDoc}
            onChange={(e) => setFormUiDoc(e.target.value)}
            placeholder={'## Ask the assistant\n\n<Field name="question" multiline />'}
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white placeholder-slate-600"
          />
        </label>
      </div>
      <div className="flex justify-end gap-2">
        <button
          type="button"
          onClick={() => setShowForm(false)}
          className="rounded-lg border border-slate-700 px-3 py-1.5 text-slate-300"
        >
          Cancel
        </button>
        <button
          type="submit"
          disabled={saving}
          className="rounded-lg bg-emerald-600 px-4 py-1.5 font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
        >
          {saving ? "Saving..." : "Save App"}
        </button>
      </div>
    </form>
  );

  // DETAIL VIEW (/apps/{org}/{domain}/{env}/{project}/{app_name}[/{tab}])
  if (appUri) {
    const app = detail?.app;
    const prof = detail?.profile;
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">User-Facing App</p>
            <div className="mt-1 flex flex-wrap items-center gap-2">
              <h1 className="text-2xl font-semibold text-white">{app?.name ?? appUri}</h1>
              {app && (
                <span className={`rounded px-2 py-0.5 text-xs font-medium ${statusBadge(app.status)}`}>{app.status}</span>
              )}
            </div>
            <p className="mt-1 font-mono text-xs text-slate-400">{appUri}</p>
            {app && (
              <p className="mt-1 text-xs text-slate-400">
                Project:{" "}
                <button
                  type="button"
                  onClick={() => onNavigate(appUriToPath(app.project_uri))}
                  className="font-mono text-indigo-300 hover:underline"
                >
                  {app.project_uri}
                </button>
              </p>
            )}
          </div>
          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              onClick={() => setShowForm((v) => !v)}
              className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 hover:border-slate-500"
            >
              {showForm ? "Close Editor" : "Edit App"}
            </button>
            {!confirmDelete ? (
              <button
                type="button"
                onClick={() => setConfirmDelete(true)}
                className="rounded-lg border border-rose-800 px-3 py-1.5 text-xs text-rose-300 hover:bg-rose-950"
              >
                Delete
              </button>
            ) : (
              <button
                type="button"
                disabled={saving}
                onClick={() => void handleDelete()}
                className="rounded-lg bg-rose-700 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-600"
              >
                Confirm Delete
              </button>
            )}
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

        {showForm && renderForm(false)}

        <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
          {(["overview", "profile", "runs", "permissions"] as const).map((tab) => (
            <button
              key={tab}
              role="tab"
              aria-selected={activeTab === tab}
              type="button"
              onClick={() => {
                setActiveTab(tab);
                setConfirmDelete(false);
                onNavigate(userAppUriToPath(appUri, tab));
              }}
              className={`rounded-lg px-3.5 py-1.5 font-medium capitalize transition ${
                activeTab === tab
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
              }`}
            >
              {tab}
              {tab === "profile" && prof?.pin_drift ? " (Drift)" : ""}
            </button>
          ))}
        </div>

        {loading && !detail && <p className="text-sm text-slate-400">Loading app details...</p>}

        {detail && app && activeTab === "overview" && (
          <div className="space-y-4">
            {(app.input_schema || app.ui_doc || app.ui_doc_ast) && (
              <section className="space-y-3 rounded-xl border border-indigo-800/70 bg-slate-900 p-5 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-3">
                  <div>
                    <h2 className="text-sm font-semibold text-white">App Start Form</h2>
                    <p className="text-[11px] text-slate-400">
                      Schema-driven launch form declared on <span className="font-mono">{app.app_uri}</span>.
                    </p>
                  </div>
                  <button
                    type="button"
                    onClick={() => setShowLaunchOpts((v) => !v)}
                    className="rounded border border-slate-700 px-2.5 py-1 text-[11px] text-slate-300 hover:border-slate-500"
                  >
                    {showLaunchOpts ? "Hide Runtime Options" : "Runtime Options"}
                  </button>
                </div>

                {showLaunchOpts && (
                  <div className="grid gap-3 rounded-lg border border-slate-800 bg-slate-950/70 p-3 sm:grid-cols-3">
                    <label className="space-y-1">
                      <span className="text-[11px] text-slate-400">Backend</span>
                      <input
                        type="text"
                        value={launchBackend}
                        onChange={(e) => setLaunchBackend(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1 font-mono text-white"
                      />
                    </label>
                    <label className="space-y-1">
                      <span className="text-[11px] text-slate-400">Model</span>
                      <input
                        type="text"
                        value={launchModel}
                        onChange={(e) => setLaunchModel(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1 font-mono text-white"
                      />
                    </label>
                    <label className="space-y-1">
                      <span className="text-[11px] text-slate-400">Optional Mock Response</span>
                      <input
                        type="text"
                        value={launchMockResponse}
                        onChange={(e) => setLaunchMockResponse(e.target.value)}
                        placeholder="Offline test reply..."
                        className="w-full rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-white"
                      />
                    </label>
                  </div>
                )}

                <UiDocRenderer
                  draftKey={`app-start:${app.app_uri}`}
                  surface="app_start"
                  ast={app.ui_doc_ast}
                  uiDocText={app.ui_doc}
                  schema={app.input_schema}
                  submitting={launching}
                  submitLabel="Launch App Run"
                  onSubmit={handleLaunchFromForm}
                  onAuthExpired={onAuthExpired}
                />

                {launchedExecId && (
                  <LiveFeedPanel
                    title={`Execution ${launchedExecId}`}
                    streamUrl={`/api/v1/executions/${encodeURIComponent(launchedExecId)}/events?level=usage`}
                    jobId={launchedExecId}
                    onNavigate={onNavigate}
                    onAuthExpired={onAuthExpired}
                    onClose={() => setLaunchedExecId(null)}
                  />
                )}
              </section>
            )}

            <div className="grid gap-4 md:grid-cols-2 text-xs">
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 space-y-2">
              <h2 className="text-sm font-semibold text-white">
                App Metadata
                <HelpTip
                  title="User-Facing App"
                  body="Config-backed access surface (web portal, CLI, API, or MCP endpoint) living inside one Project. Runs launched through this app inherit its default experiment and pinned governance profile."
                  uri="app://org/domain/env/project/app_name"
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <p className="text-slate-300">{app.description || "No description provided."}</p>
              <p className="text-slate-400">
                Owner: <span className="text-slate-200">{app.owner || "—"}</span>
              </p>
              <p className="text-slate-400">
                Config SHA: <span className="font-mono text-slate-300">{app.sha256 ? app.sha256.slice(0, 12) : "—"}</span>
                {" "}&middot; Tenant: <span className="font-mono text-slate-300">{app.tenant ?? "shared"}</span>
              </p>
              <div className="pt-2 border-t border-slate-800 space-y-1">
                <p className="text-slate-400">
                  Default experiment:{" "}
                  {app.default_experiment ? (
                    <button
                      type="button"
                      onClick={() => onNavigate(expUriToPath(app.default_experiment!))}
                      className="font-mono text-indigo-300 hover:underline"
                    >
                      {app.default_experiment}
                    </button>
                  ) : (
                    <span className="text-slate-500">Inherits project default</span>
                  )}
                </p>
                {(app.canary_experiments?.length ?? 0) > 0 && (
                  <p className="text-slate-400">
                    Canaries:{" "}
                    {app.canary_experiments!.map((c) => (
                      <button
                        key={c}
                        type="button"
                        onClick={() => onNavigate(expUriToPath(c))}
                        className="mr-2 font-mono text-amber-300 hover:underline"
                      >
                        {c}
                      </button>
                    ))}
                  </p>
                )}
                {(app.experiments?.length ?? 0) > 0 && (
                  <p className="text-slate-400">
                    Linked experiments:{" "}
                    {app.experiments!.map((ex) => (
                      <button
                        key={ex}
                        type="button"
                        onClick={() => onNavigate(expUriToPath(ex))}
                        className="mr-2 font-mono text-slate-300 hover:text-indigo-300 hover:underline"
                      >
                        {ex}
                      </button>
                    ))}
                  </p>
                )}
              </div>
            </section>
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 space-y-3">
              <h2 className="text-sm font-semibold text-white">
                Surfaces &amp; Entrypoints
                <HelpTip
                  title="Surfaces & Entrypoints"
                  body="Declares how users or callers reach this app (e.g., react_app, cli, api, mcp) and the HTTP/CLI entrypoints it exposes."
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <div className="flex flex-wrap gap-1.5">
                {app.surfaces.length === 0 ? (
                  <span className="text-slate-500">No surfaces declared</span>
                ) : (
                  app.surfaces.map((s) => (
                    <span key={s} className="rounded bg-indigo-950/70 px-2 py-0.5 font-mono text-indigo-300">
                      {s}
                    </span>
                  ))
                )}
              </div>
              <div className="flex flex-wrap gap-1.5">
                {app.entrypoints.length === 0 ? (
                  <span className="text-slate-500">No entrypoints declared</span>
                ) : (
                  app.entrypoints.map((ep) => (
                    <span key={ep} className="rounded bg-slate-800 px-2 py-0.5 font-mono text-slate-200">
                      {ep}
                    </span>
                  ))
                )}
              </div>
            </section>
            </div>
          </div>
        )}

        {detail && activeTab === "profile" && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-3">
            <h2 className="text-sm font-semibold text-white">Bound Governance Profile</h2>
            {!prof ? (
              <p className="text-slate-500">No profile bound to this app yet.</p>
            ) : prof.status === "redacted" ? (
              <div className="rounded-lg border border-purple-800 bg-purple-950/40 p-4 text-purple-200">
                Bound profile <span className="font-mono">{prof.uri}</span> is redacted under your current permissions.
              </div>
            ) : prof.status === "error" ? (
              <div className="rounded-lg border border-rose-800 bg-rose-950/40 p-4 text-rose-200">
                Could not load profile {prof.uri}: {prof.error}
              </div>
            ) : (
              <>
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div>
                    <button
                      type="button"
                      onClick={() => onNavigate(profileUriToPath(prof.uri))}
                      className="font-mono text-indigo-300 hover:underline"
                    >
                      {prof.uri}
                    </button>
                    <p className="mt-0.5 font-mono text-[11px] text-slate-400">
                      pinned: {prof.profile_pin || "unpinned"}
                    </p>
                  </div>
                  {prof.pin_drift && prof.latest_pin && (
                    <div className="flex items-center gap-2">
                      <span className="rounded bg-amber-950/80 px-2 py-1 text-amber-300">Pin Drift detected</span>
                      <button
                        type="button"
                        disabled={saving}
                        onClick={() => void handleUpdatePin(prof.latest_pin!)}
                        className="rounded-lg bg-amber-600 px-3 py-1 font-medium text-white hover:bg-amber-500"
                      >
                        Update Pin
                      </button>
                    </div>
                  )}
                </div>
                {(prof.warnings?.length ?? 0) > 0 && (
                  <div className="rounded-lg border border-amber-700 bg-amber-950/50 p-3 text-amber-200 space-y-1">
                    {prof.warnings?.map((w, i) => (
                      <p key={i}>Warning: {w}</p>
                    ))}
                  </div>
                )}
                <pre className="overflow-x-auto rounded border border-slate-800 bg-slate-950 p-3 font-mono text-[11px] text-slate-300">
                  {JSON.stringify(prof.resolution?.resolved ?? {}, null, 2)}
                </pre>
              </>
            )}
          </section>
        )}

        {detail && activeTab === "runs" && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <h2 className="text-sm font-semibold text-white">App Runs ({detail.runs.length})</h2>
            {detail.runs.length === 0 ? (
              <p className="mt-3 text-slate-500">No runs recorded for this app yet.</p>
            ) : (
              <div className="mt-3 space-y-1.5">
                {detail.runs.map((r) => (
                  <div
                    key={r.run_id}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2"
                  >
                    <button
                      type="button"
                      onClick={() => onNavigate(runPath(r.run_id))}
                      className="font-mono text-indigo-300 hover:underline"
                    >
                      {r.run_id}
                    </button>
                    <span className="font-mono text-[11px] text-slate-400">
                      {r.status} &middot; {r.profile_pin || "no profile pin"}
                    </span>
                  </div>
                ))}
              </div>
            )}
          </section>
        )}

        {detail && activeTab === "permissions" && (
          <div className="grid gap-4 md:grid-cols-2 text-xs">
            {[detail.permissions.app, detail.permissions.project].map((matrix) => (
              <section key={matrix.resource} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white break-all">{matrix.resource}</h2>
                <p className="mt-0.5 text-[11px] text-slate-400">broker: {matrix.broker}</p>
                <div className="mt-3 space-y-1">
                  {matrix.effective.slice(0, 12).map((row, idx) => (
                    <div key={idx} className="flex items-center justify-between border-b border-slate-800/60 py-1">
                      <span className="font-mono text-slate-300">
                        {row.role} &middot; {row.action}
                      </span>
                      <span className={row.decision === "grant" ? "text-emerald-300" : "text-rose-300"}>
                        {row.decision}
                      </span>
                    </div>
                  ))}
                </div>
              </section>
            ))}
          </div>
        )}
      </div>
    );
  }

  // INDEX VIEW (/apps)
  const q = searchQuery.trim().toLowerCase();
  const visible = apps.filter((a) => {
    if (surfaceFilter && !a.surfaces.includes(surfaceFilter)) return false;
    if (!q) return true;
    return (
      a.app_uri.toLowerCase().includes(q) ||
      a.name.toLowerCase().includes(q) ||
      a.project_uri.toLowerCase().includes(q) ||
      a.description.toLowerCase().includes(q)
    );
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Workspace</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Apps ({visible.length})
            <HelpTip
              title="Apps (Access Surfaces)"
              body="Each App is a 5-segment user-facing instantiation (web portal, CLI, API, or MCP server) inside a Project, stored in provcat apps config and bound to experiments and a pinned governance profile."
              uri="app://org/domain/env/project/app_name"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            User-facing <span className="font-mono text-indigo-300">app://</span> instantiations registered in provcat
            config under their owning project, bound to experiments and governance profiles.
          </p>
        </div>
        <button
          type="button"
          onClick={() => {
            setShowForm((v) => {
              if (!v) resetCreateForm();
              return !v;
            });
          }}
          className="rounded-lg bg-indigo-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
        >
          {showForm ? "Close Drawer" : "+ Register App"}
        </button>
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

      {showForm && renderForm(true)}

      <div className="flex flex-wrap items-center gap-2 text-xs">
        <select
          aria-label="Filter by project"
          value={projectFilter}
          onChange={(e) => {
            const nextProject = e.target.value;
            setProjectFilter(nextProject);
            const params = new URLSearchParams();
            if (nextProject) params.set("project", nextProject);
            if (statusFilter) params.set("status", statusFilter);
            if (surfaceFilter) params.set("surface", surfaceFilter);
            const qs = params.toString();
            onNavigate(qs ? `/apps?${qs}` : "/apps", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All projects</option>
          {projects.map((p) => (
            <option key={p.uri} value={p.uri}>
              {p.uri}
            </option>
          ))}
        </select>
        <select
          aria-label="Filter by status"
          value={statusFilter}
          onChange={(e) => {
            const nextStatus = e.target.value;
            setStatusFilter(nextStatus);
            const params = new URLSearchParams();
            if (projectFilter) params.set("project", projectFilter);
            if (nextStatus) params.set("status", nextStatus);
            if (surfaceFilter) params.set("surface", surfaceFilter);
            const qs = params.toString();
            onNavigate(qs ? `/apps?${qs}` : "/apps", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All statuses</option>
          {APP_STATUSES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        <select
          aria-label="Filter by surface"
          value={surfaceFilter}
          onChange={(e) => {
            const nextSurface = e.target.value;
            setSurfaceFilter(nextSurface);
            const params = new URLSearchParams();
            if (projectFilter) params.set("project", projectFilter);
            if (statusFilter) params.set("status", statusFilter);
            if (nextSurface) params.set("surface", nextSurface);
            const qs = params.toString();
            onNavigate(qs ? `/apps?${qs}` : "/apps", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All surfaces</option>
          {SURFACES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
      </div>

      {loading ? (
        <p className="text-sm text-slate-400">Loading apps...</p>
      ) : visible.length === 0 ? (
        <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No user-facing apps match the active filters.
        </p>
      ) : (
        <div className="grid gap-4 md:grid-cols-2">
          {visible.map((a) => (
            <div
              key={a.app_uri}
              className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs"
            >
              <div>
                <div className="flex items-start justify-between gap-2">
                  <button
                    type="button"
                    onClick={() => onNavigate(userAppUriToPath(a.app_uri))}
                    className="text-left text-base font-semibold text-white hover:text-indigo-300"
                  >
                    {a.name}
                  </button>
                  <span className={`rounded px-2 py-0.5 text-[11px] font-medium ${statusBadge(a.status)}`}>
                    {a.status}
                  </span>
                </div>
                <p className="mt-1 font-mono text-[11px] text-slate-400 break-all">{a.app_uri}</p>
                {a.description && <p className="mt-2 text-slate-300">{a.description}</p>}
              </div>
              <div className="mt-4 space-y-1.5 border-t border-slate-800 pt-3">
                <p className="text-[11px] text-slate-400">
                  Project:{" "}
                  <button
                    type="button"
                    onClick={() => onNavigate(appUriToPath(a.project_uri))}
                    className="font-mono text-indigo-300 hover:underline"
                  >
                    {a.project_uri}
                  </button>
                </p>
                {a.profile_uri && (
                  <p className="text-[11px] text-slate-400">
                    Profile:{" "}
                    <button
                      type="button"
                      onClick={() => onNavigate(profileUriToPath(a.profile_uri!))}
                      className="font-mono text-emerald-300 hover:underline"
                    >
                      {a.profile_uri}
                    </button>
                  </p>
                )}
                <div className="flex flex-wrap gap-1 pt-1">
                  {a.surfaces.map((s) => (
                    <span key={s} className="rounded bg-indigo-950/70 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300">
                      {s}
                    </span>
                  ))}
                  {a.entrypoints.map((ep) => (
                    <span key={ep} className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-slate-300">
                      {ep}
                    </span>
                  ))}
                </div>
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
