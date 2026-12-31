import { useCallback, useEffect, useState } from "react";
import {
  ApiError,
  cancelExecution,
  fetchAgents,
  fetchExecutions,
  fetchRuns,
  reconcileExecutions,
  resumeExecution,
  showAgent,
} from "../api";
import type { AgentDetailResponse, AgentsListResponse, ExecutionsListResponse, RunsListResponse } from "../types";
import { appUriToPath, auditPath, expUriToPath, runPath, userAppUriToPath, waitPath } from "../urlState";
import { EvidenceWorkspace } from "./EvidenceWorkspace";
import { HelpTip } from "./HelpTip";
import { LiveFeedPanel } from "./LiveFeedPanel";
import { RunLauncher } from "./RunLauncher";

interface RunsViewProps {
  runId: string | null;
  runTab?: string;
  initialAuditTab?: string;
  initialStatusFilter?: string;
  initialAgentName?: string;
  defaultOrg: string;
  defaultActor: string;
  searchQuery: string;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
}

type AuditTab = "runs" | "jobs" | "agents";

function normalizeAuditTab(raw?: string): AuditTab {
  if (raw === "jobs" || raw === "agents") return raw;
  return "runs";
}

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

export function RunsView({
  runId,
  runTab = "overview",
  initialAuditTab = "runs",
  initialStatusFilter = "",
  initialAgentName = "",
  defaultOrg,
  defaultActor,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: RunsViewProps) {
  const [listData, setListData] = useState<RunsListResponse | null>(null);
  const [auditTab, setAuditTab] = useState<AuditTab>(() => normalizeAuditTab(initialAuditTab));
  const [jobsData, setJobsData] = useState<ExecutionsListResponse | null>(null);
  const [agentsData, setAgentsData] = useState<AgentsListResponse | null>(null);
  const [selectedAgent, setSelectedAgent] = useState<AgentDetailResponse | null>(null);
  const [streamJobId, setStreamJobId] = useState<string | null>(null);
  const [showLauncher, setShowLauncher] = useState(false);
  const [statusFilter, setStatusFilter] = useState<string>(initialStatusFilter);
  const [surfaceFilter, setSurfaceFilter] = useState<string>("");
  const [sessionFilter, setSessionFilter] = useState<string>("");
  const [includeInternal, setIncludeInternal] = useState(false);
  const [reconciling, setReconciling] = useState(false);
  const [reconcileNotice, setReconcileNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setAuditTab(normalizeAuditTab(initialAuditTab));
  }, [initialAuditTab]);

  useEffect(() => {
    setStatusFilter(initialStatusFilter);
  }, [initialStatusFilter]);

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

  const loadJobs = useCallback(() => {
    fetchExecutions().then(setJobsData).catch(handleApiError);
  }, [handleApiError]);

  useEffect(() => {
    if (runId) return;
    let alive = true;
    setError(null);
    setShowLauncher(false);
    loadJobs();
    fetchAgents()
      .then((res) => {
        if (alive) setAgentsData(res);
      })
      .catch((err) => {
        if (alive) handleApiError(err);
      });
    return () => {
      alive = false;
    };
  }, [runId, handleApiError, loadJobs]);

  const cleanSessionFilter = sessionFilter.trim();
  const sessionFilterInvalid =
    cleanSessionFilter.length > 0 &&
    (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(cleanSessionFilter) || cleanSessionFilter.includes(".."));

  useEffect(() => {
    if (runId) return;
    const cleanSurface = surfaceFilter.trim();
    if (sessionFilterInvalid) {
      return;
    }
    let alive = true;
    const timer = window.setTimeout(() => {
      setError(null);
      fetchRuns({
        status: statusFilter || undefined,
        surface: cleanSurface || undefined,
        session_id: cleanSessionFilter || undefined,
        include_internal: includeInternal,
      })
        .then((res) => {
          if (alive) setListData(res);
        })
        .catch((err) => {
          if (alive) handleApiError(err);
        });
    }, cleanSurface || cleanSessionFilter ? 250 : 0);
    return () => {
      alive = false;
      window.clearTimeout(timer);
    };
  }, [runId, statusFilter, surfaceFilter, cleanSessionFilter, sessionFilterInvalid, includeInternal, handleApiError]);

  useEffect(() => {
    if (runId || !initialAgentName) {
      setSelectedAgent(null);
      return;
    }
    let alive = true;
    showAgent(initialAgentName)
      .then((res) => {
        if (alive) setSelectedAgent(res);
      })
      .catch((err) => {
        if (alive) handleApiError(err);
      });
    return () => {
      alive = false;
    };
  }, [runId, initialAgentName, handleApiError]);

  async function handleCancelJob(jobId: string) {
    setError(null);
    try {
      await cancelExecution(jobId);
      loadJobs();
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleReconcileJobs() {
    setReconciling(true);
    setError(null);
    setReconcileNotice(null);
    try {
      const res = await reconcileExecutions();
      const count = res.reconciled_executions.length;
      setReconcileNotice(
        count === 0 ? "No stale executions found." : `Reconciled ${count} stale execution${count === 1 ? "" : "s"}.`,
      );
      loadJobs();
    } catch (err) {
      handleApiError(err);
    } finally {
      setReconciling(false);
    }
  }

  function handleInspectAgent(name: string) {
    setError(null);
    onNavigate(auditPath("agents", { agent: name }));
  }

  // RUN EVIDENCE WORKSPACE (/runs/{run_id}/{tab?})
  if (runId) {
    return (
      <EvidenceWorkspace
        runId={runId}
        initialTab={runTab}
        defaultOrg={defaultOrg}
        defaultActor={defaultActor}
        onNavigate={onNavigate}
        onAuthExpired={onAuthExpired}
      />
    );
  }

  // AUDIT & RUNS LEDGER (/audit)
  const q = searchQuery.trim().toLowerCase();
  async function handleResumeJob(jobId: string) {
    setError(null);
    try {
      await resumeExecution(jobId);
      loadJobs();
    } catch (err) {
      handleApiError(err);
    }
  }

  const visibleRuns = (listData?.runs ?? []).filter((r) => {
    if (!q) return true;
    return (
      r.run_id.toLowerCase().includes(q) ||
      (r.project_uri || "").toLowerCase().includes(q) ||
      (r.app_uri || "").toLowerCase().includes(q) ||
      (r.experiment_id || "").toLowerCase().includes(q) ||
      (r.actor || "").toLowerCase().includes(q) ||
      (r.surface || "").toLowerCase().includes(q) ||
      (r.session_id || "").toLowerCase().includes(q)
    );
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Audit &amp; Evidence</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Runs ({visibleRuns.length})
            <HelpTip
              title="Audit & Runs Ledger"
              body="Lists recorded runs in provevi SQLite. Toggle 'Show DAG & judge runs' to inspect coordinator and judge child runs alongside agent runs, or switch to Executions for worker jobs."
              uri="run://org/domain/env/project/experiment/<run_id>"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Click any run to inspect its evidence chain, staged inputs, access decisions and run cryptographic
            verification.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={() => setShowLauncher((v) => !v)}
            className="rounded-lg bg-indigo-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
          >
            {showLauncher ? "Hide Launcher" : "+ Launch Run"}
          </button>
          {auditTab === "runs" && (
            <>
              <label className="flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-300">
                <input
                  type="checkbox"
                  checked={includeInternal}
                  onChange={(e) => setIncludeInternal(e.target.checked)}
                />
                Show DAG &amp; judge runs
              </label>
              <input
                aria-label="Filter by surface"
                value={surfaceFilter}
                onChange={(e) => setSurfaceFilter(e.target.value)}
                placeholder="Surface (e.g. react_app)"
                className="w-40 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white"
              />
              <div className="flex flex-col">
                <input
                  aria-label="Filter by session ID"
                  aria-invalid={sessionFilterInvalid}
                  value={sessionFilter}
                  onChange={(e) => setSessionFilter(e.target.value)}
                  placeholder="Session ID"
                  className={`w-36 rounded-lg border bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white ${
                    sessionFilterInvalid ? "border-amber-500" : "border-slate-700"
                  }`}
                />
                {sessionFilterInvalid && (
                  <span className="mt-0.5 text-[10px] text-amber-300">
                    Use A-Z, 0-9, ., _, :, - (no &ldquo;..&rdquo;)
                  </span>
                )}
              </div>
              <select
                aria-label="Filter by run status"
                value={statusFilter}
                onChange={(e) => {
                  const nextStatus = e.target.value;
                  setStatusFilter(nextStatus);
                  onNavigate(auditPath("runs", { status: nextStatus }));
                }}
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
              >
                <option value="">All statuses</option>
                <option value="completed">completed</option>
                <option value="failed">failed</option>
              </select>
            </>
          )}
        </div>
      </div>

      <div className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
        {(
          [
            ["runs", `Runs (${visibleRuns.length})`],
            ["jobs", `Executions (${jobsData?.executions.length ?? 0})`],
            ["agents", `Agents (${agentsData?.agents.length ?? 0})`],
          ] as const
        ).map(([id, label]) => (
          <button
            key={id}
            type="button"
            onClick={() => {
              setAuditTab(id);
              onNavigate(auditPath(id, id === "runs" ? { status: statusFilter } : undefined));
            }}
            className={`rounded-lg px-3.5 py-1.5 font-medium ${
              auditTab === id
                ? "bg-indigo-600 text-white"
                : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
            }`}
          >
            {label}
          </button>
        ))}
      </div>

      {showLauncher && (
        <RunLauncher
          defaultOrg={defaultOrg}
          defaultActor={defaultActor}
          onNavigate={onNavigate}
          onAuthExpired={onAuthExpired}
          onClose={() => setShowLauncher(false)}
          onJobStarted={() => {
            loadJobs();
            onNavigate(auditPath("jobs"));
          }}
        />
      )}

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}

      {auditTab === "jobs" && (
        <div className="space-y-4">
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-slate-400">
            <span>
              Workers active: {jobsData?.running_count ?? 0} / {jobsData?.max_concurrent_jobs ?? 0}
              {reconcileNotice && <span className="ml-3 text-emerald-300">{reconcileNotice}</span>}
            </span>
            <div className="flex items-center gap-2">
              <button
                type="button"
                disabled={reconciling}
                onClick={() => void handleReconcileJobs()}
                className="rounded-lg border border-amber-700/80 px-3 py-1 text-amber-200 hover:border-amber-500 disabled:opacity-50"
              >
                {reconciling ? "Reconciling..." : "Reconcile Stale"}
              </button>
              <button
                type="button"
                onClick={loadJobs}
                className="rounded-lg border border-slate-700 px-3 py-1 text-slate-300 hover:border-slate-500"
              >
                Refresh Queue
              </button>
            </div>
          </div>
          {streamJobId && (
            <LiveFeedPanel
              title={`Execution ${streamJobId}`}
              streamUrl={`/api/v1/executions/${encodeURIComponent(streamJobId)}/events?level=bodies`}
              jobId={streamJobId}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
              onFinished={() => loadJobs()}
              onClose={() => setStreamJobId(null)}
            />
          )}
          <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900 p-4">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-slate-400">
                  <th className="py-2 pr-3 font-medium">Execution ID</th>
                  <th className="px-2 py-2 font-medium">Kind</th>
                  <th className="px-2 py-2 font-medium">Status</th>
                  <th className="px-2 py-2 font-medium">Run ID</th>
                  <th className="px-2 py-2 font-medium">Actor</th>
                  <th className="px-2 py-2 font-medium">Created</th>
                  <th className="px-2 py-2 font-medium">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {(jobsData?.executions ?? []).map((j) => (
                  <tr key={j.execution_id}>
                    <td className="py-2 pr-3 font-mono text-slate-200">{j.execution_id}</td>
                    <td className="px-2 py-2 font-mono text-indigo-300">{j.kind}</td>
                    <td className="px-2 py-2">
                      <span
                        className={`rounded px-1.5 py-0.5 text-[11px] ${
                          j.status === "completed"
                            ? "bg-emerald-950/80 text-emerald-300"
                            : j.status === "waiting_human" || j.status === "paused"
                              ? "bg-amber-950/80 text-amber-300"
                              : j.status === "running" || j.status === "queued"
                                ? "bg-indigo-950/80 text-indigo-300"
                                : "bg-rose-950/80 text-rose-300"
                        }`}
                      >
                        {j.status}
                      </span>
                    </td>
                    <td className="px-2 py-2 font-mono">
                      {j.run_id ? (
                        <button
                          type="button"
                          onClick={() => onNavigate(runPath(j.run_id!))}
                          className="text-indigo-300 hover:underline"
                        >
                          {j.run_id}
                        </button>
                      ) : (
                        <span className="text-slate-500">—</span>
                      )}
                    </td>
                    <td className="px-2 py-2 text-slate-300">{j.requested_by}</td>
                    <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{j.started_at ?? "—"}</td>
                    <td className="px-2 py-2">
                      <div className="flex gap-2">
                        <button
                          type="button"
                          onClick={() => setStreamJobId(j.execution_id)}
                          className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-indigo-300 hover:border-indigo-500"
                        >
                          Stream
                        </button>
                        {typeof j.metadata?.active_wait_id === "string" && j.metadata.active_wait_id && (
                          <a
                            href={waitPath(j.metadata.active_wait_id)}
                            onClick={(e) => {
                              if (!e.metaKey && !e.ctrlKey && !e.shiftKey && e.button === 0) {
                                e.preventDefault();
                                onNavigate(waitPath(j.metadata.active_wait_id as string));
                              }
                            }}
                            className="rounded border border-amber-700 px-2 py-0.5 text-[11px] text-amber-300 hover:bg-amber-950"
                          >
                            Review Wait
                          </a>
                        )}
                        {(j.status === "paused" || j.status === "waiting_human") && (
                          <button
                            type="button"
                            onClick={() => void handleResumeJob(j.execution_id)}
                            className="rounded border border-emerald-700 px-2 py-0.5 text-[11px] text-emerald-300 hover:bg-emerald-950"
                          >
                            Resume
                          </button>
                        )}
                        {(j.status === "queued" || j.status === "running") && (
                          <button
                            type="button"
                            onClick={() => void handleCancelJob(j.execution_id)}
                            className="rounded border border-rose-800 px-2 py-0.5 text-[11px] text-rose-300 hover:bg-rose-950"
                          >
                            Cancel
                          </button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
                {(jobsData?.executions ?? []).length === 0 && (
                  <tr>
                    <td colSpan={7} className="py-6 text-center text-slate-500">
                      No jobs enqueued yet. Launch a run or walkthrough to see live worker execution.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {auditTab === "agents" && (
        <div className="space-y-4">
          <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900 p-4">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-slate-400">
                  <th className="py-2 pr-3 font-medium">Agent Class</th>
                  <th className="px-2 py-2 font-medium">Spec Versions</th>
                  <th className="px-2 py-2 font-medium">Runs</th>
                  <th className="px-2 py-2 font-medium">Created</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {(agentsData?.agents ?? []).map((ag) => (
                  <tr key={ag.id}>
                    <td className="py-2 pr-3 font-mono">
                      <button
                        type="button"
                        onClick={() => handleInspectAgent(ag.id)}
                        className="text-indigo-300 hover:underline"
                      >
                        {ag.id}
                      </button>
                    </td>
                    <td className="px-2 py-2 text-slate-300">{ag.versions}</td>
                    <td className="px-2 py-2 text-slate-300">{ag.runs}</td>
                    <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{ag.created_at || "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {selectedAgent && (
            <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <h2 className="font-mono text-sm font-semibold text-white">{selectedAgent.agent.id}</h2>
              {selectedAgent.agent.versions.map((v) => (
                <div key={v.spec_sha256} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                  <p className="font-mono text-indigo-300">
                    spec_sha256: {v.spec_sha256.slice(0, 16)} &middot; {v.runs.length} runs
                  </p>
                  <pre className="mt-2 max-h-40 overflow-auto font-mono text-[11px] text-slate-300">
                    {JSON.stringify(v.settings, null, 2)}
                  </pre>
                </div>
              ))}
            </section>
          )}
        </div>
      )}

      {auditTab === "runs" &&
        (listData && !listData.configured ? (
        <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No SQLite evidence database is connected.
        </div>
      ) : (
        <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900 p-4">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="py-2 pr-3 font-medium">Run ID</th>
                <th className="px-2 py-2 font-medium">Status</th>
                <th className="px-2 py-2 font-medium">Project</th>
                <th className="px-2 py-2 font-medium">App</th>
                <th className="px-2 py-2 font-medium">Experiment</th>
                <th className="px-2 py-2 font-medium">Model</th>
                <th className="px-2 py-2 font-medium">Started</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {visibleRuns.map((r) => (
                <tr key={r.run_id}>
                  <td className="py-2.5 pr-3 font-mono">
                    <button
                      type="button"
                      onClick={() => onNavigate(runPath(r.run_id))}
                      className="text-indigo-300 hover:underline"
                    >
                      {r.run_id}
                    </button>
                    {r.run_kind && r.run_kind !== "agent" && (
                      <span className="ml-1.5 rounded bg-amber-950/70 px-1.5 py-0.5 text-[10px] text-amber-300">
                        {r.run_kind}
                      </span>
                    )}
                    {r.surface && (
                      <span className="ml-1.5 rounded bg-cyan-950/70 px-1.5 py-0.5 text-[10px] text-cyan-300">
                        {r.surface}
                      </span>
                    )}
                  </td>
                  <td className="px-2 py-2.5">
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
                  <td className="px-2 py-2.5 font-mono text-slate-300">
                    {r.project_uri ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(appUriToPath(r.project_uri!))}
                        className="text-sky-300 hover:underline"
                      >
                        {shortName(r.project_uri)}
                      </button>
                    ) : (
                      <span className="text-slate-500">—</span>
                    )}
                  </td>
                  <td className="px-2 py-2.5 font-mono text-slate-300">
                    {r.app_uri ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(userAppUriToPath(r.app_uri!))}
                        className="text-emerald-300 hover:underline"
                      >
                        {shortName(r.app_uri)}
                      </button>
                    ) : (
                      <span className="text-slate-500">—</span>
                    )}
                  </td>
                  <td className="px-2 py-2.5 font-mono text-slate-300">
                    {r.experiment_id ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(expUriToPath(`experiment://${r.experiment_id}`))}
                        className="hover:text-indigo-300 hover:underline"
                      >
                        {shortName(r.experiment_id)}
                      </button>
                    ) : (
                      <span className="text-slate-500">—</span>
                    )}
                  </td>
                  <td className="px-2 py-2.5 font-mono text-slate-400">{r.model || "—"}</td>
                  <td className="px-2 py-2.5 font-mono text-[11px] text-slate-400">{r.started_at || "—"}</td>
                </tr>
              ))}
              {visibleRuns.length === 0 && (
                <tr>
                  <td colSpan={7} className="py-6 text-center text-slate-500">
                    No runs match the current filter.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
        ))}
    </div>
  );
}
