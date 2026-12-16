import { useCallback, useEffect, useRef, useState } from "react";
import {
  ApiError,
  evidenceOutputDownloadUrl,
  exportRunToMlflow,
  fetchEvidenceOutputPreview,
  fetchEvidencePayload,
  fetchEvidenceReplay,
  fetchEvidenceWorkspace,
  fetchRerunSpec,
  verifyRunEvidence,
} from "../api";
import type {
  EvidenceMlflowResponse,
  EvidenceOutputPreviewResponse,
  EvidencePayloadResponse,
  EvidenceReplayResponse,
  EvidenceVerifyResponse,
  EvidenceWorkspaceResponse,
} from "../types";
import { appUriToPath, dataUriToPath, expUriToPath, normalizeRunTab, runPath, userAppUriToPath } from "../urlState";
import { HelpTip } from "./HelpTip";
import { LiveFeedPanel } from "./LiveFeedPanel";
import { RunLauncher, type RunLauncherInitial } from "./RunLauncher";

type EvidenceTab = "overview" | "events" | "spans" | "access" | "io" | "telemetry" | "replay";
type VisibilityLevel = "names" | "usage" | "bodies";

const LEVEL_ORDER: Record<VisibilityLevel, number> = { names: 0, usage: 1, bodies: 2 };
const ALL_LEVELS: readonly VisibilityLevel[] = ["names", "usage", "bodies"];

function allowedMlflowLevelsFor(serverLevel: string, hasBodiesAccess: boolean): VisibilityLevel[] {
  const maxOrder = LEVEL_ORDER[serverLevel as VisibilityLevel] ?? LEVEL_ORDER.usage;
  return ALL_LEVELS.filter((lvl) => LEVEL_ORDER[lvl] <= maxOrder && (lvl !== "bodies" || hasBodiesAccess));
}

const TABS: { id: EvidenceTab; label: string }[] = [
  { id: "overview", label: "1. Overview & Verify" },
  { id: "events", label: "2. Timeline & Payloads" },
  { id: "spans", label: "3. Span Waterfall" },
  { id: "access", label: "4. Access Log" },
  { id: "io", label: "5. Inputs & Outputs" },
  { id: "telemetry", label: "6. Telemetry" },
  { id: "replay", label: "7. Filtered Replay" },
];

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

interface EvidenceWorkspaceProps {
  runId: string;
  initialTab?: string;
  defaultOrg: string;
  defaultActor: string;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
}

export function EvidenceWorkspace({
  runId,
  initialTab = "overview",
  defaultOrg,
  defaultActor,
  onNavigate,
  onAuthExpired,
}: EvidenceWorkspaceProps) {
  const [tab, setTab] = useState<EvidenceTab>(() => normalizeRunTab(initialTab) as EvidenceTab);
  const [data, setData] = useState<EvidenceWorkspaceResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showRunStream, setShowRunStream] = useState(false);
  const [showLauncher, setShowLauncher] = useState(false);
  const [launcherInitial, setLauncherInitial] = useState<RunLauncherInitial | null>(null);
  const [launcherKey, setLauncherKey] = useState(0);

  // Tab 1: verification + external bundle
  const [bundleUri, setBundleUri] = useState("");
  const [requireBundle, setRequireBundle] = useState(false);
  const [verifyRes, setVerifyRes] = useState<EvidenceVerifyResponse | null>(null);
  const [verifying, setVerifying] = useState(false);

  // Tab 2: expanded event + payloads cache
  const [expandedSeq, setExpandedSeq] = useState<number | null>(null);
  const [payloads, setPayloads] = useState<Record<string, EvidencePayloadResponse>>({});
  const [loadingPayload, setLoadingPayload] = useState<string | null>(null);

  // Tab 5: output preview
  const [outputPreview, setOutputPreview] = useState<EvidenceOutputPreviewResponse | null>(null);

  // Tab 6: MLflow copy
  const [mlflowLevel, setMlflowLevel] = useState<VisibilityLevel>("usage");
  const [mlflowRes, setMlflowRes] = useState<EvidenceMlflowResponse | null>(null);
  const [copyingMlflow, setCopyingMlflow] = useState(false);

  // Tab 7: policy-filtered replay
  const [replayLevel, setReplayLevel] = useState<VisibilityLevel>("usage");
  const [replayRes, setReplayRes] = useState<EvidenceReplayResponse | null>(null);
  const [replayError, setReplayError] = useState<string | null>(null);
  const [loadingReplay, setLoadingReplay] = useState(false);

  const activeRunIdRef = useRef(runId);
  activeRunIdRef.current = runId;
  const replaySeqRef = useRef(0);
  const replayAttemptedRef = useRef<string | null>(null);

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

  useEffect(() => {
    setTab(normalizeRunTab(initialTab) as EvidenceTab);
  }, [initialTab]);

  useEffect(() => {
    let cancelled = false;
    setError(null);
    setData(null);
    setVerifyRes(null);
    setVerifying(false);
    setBundleUri("");
    setRequireBundle(false);
    setExpandedSeq(null);
    setPayloads({});
    setLoadingPayload(null);
    setOutputPreview(null);
    setMlflowRes(null);
    setCopyingMlflow(false);
    setReplayLevel("usage");
    setReplayRes(null);
    setReplayError(null);
    setLoadingReplay(false);
    replaySeqRef.current += 1;
    replayAttemptedRef.current = null;
    setShowRunStream(false);
    setShowLauncher(false);
    setLauncherInitial(null);

    fetchEvidenceWorkspace(runId)
      .then((res) => {
        if (cancelled || activeRunIdRef.current !== runId) return;
        setData(res);
        const allowed = allowedMlflowLevelsFor(res.mlflow_level, res.has_bodies_access);
        setMlflowLevel(allowed[allowed.length - 1] ?? "names");
      })
      .catch((err) => {
        if (cancelled || activeRunIdRef.current !== runId) return;
        handleApiError(err);
      });

    return () => {
      cancelled = true;
    };
  }, [runId, handleApiError]);

  async function handlePrepareRerun() {
    const reqRunId = runId;
    setError(null);
    try {
      const res = await fetchRerunSpec(reqRunId);
      if (activeRunIdRef.current !== reqRunId) return;
      const rf = res.run_file;
      setLauncherInitial({
        org: String(rf.run.org || defaultOrg),
        domain: String(rf.run.domain || "default"),
        env: String(rf.run.env || "dev"),
        bundleScheme: typeof rf.run.bundle_scheme === "string" ? rf.run.bundle_scheme : undefined,
        project: rf.project,
        app: rf.app,
        experiment: rf.experiment,
        parentRun: res.parent_run,
        agentName: String(rf.agent.name || ""),
        backend: String(rf.agent.backend || "litellm"),
        model: String(rf.agent.model || ""),
        prompt: String(rf.agent.prompt ?? ""),
        instructions: String(rf.agent.instructions ?? ""),
        inputs: Array.isArray(rf.agent.inputs)
          ? rf.agent.inputs
              .map((item) => (typeof item === "string" ? item : item?.uri || ""))
              .filter(Boolean)
          : [],
        tools: Array.isArray(rf.agent.tools) ? rf.agent.tools.map(String) : [],
        mcpServers: Array.isArray(rf.agent.mcp_servers) ? rf.agent.mcp_servers.map(String) : [],
        provcatRoPrefixes: Array.isArray(rf.agent.provcat_ro_prefixes)
          ? rf.agent.provcat_ro_prefixes.map(String)
          : [],
        stream: typeof rf.agent.stream === "boolean" ? rf.agent.stream : true,
        profilePin: typeof rf.profile_pin === "string" ? rf.profile_pin : (data?.run.profile_pin ?? undefined),
        surface: data?.run.surface ?? undefined,
        sessionId: data?.run.session_id ?? undefined,
        yaml: res.yaml,
      });
      setLauncherKey((k) => k + 1);
      setShowLauncher(true);
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      handleApiError(err);
    }
  }

  async function handleVerify() {
    const reqRunId = runId;
    setVerifying(true);
    setError(null);
    try {
      const res = await verifyRunEvidence(reqRunId, {
        bundle: bundleUri.trim() || null,
        require_bundle: requireBundle,
      });
      if (activeRunIdRef.current !== reqRunId) return;
      setVerifyRes(res);
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      handleApiError(err);
    } finally {
      if (activeRunIdRef.current === reqRunId) {
        setVerifying(false);
      }
    }
  }

  async function handleFetchPayload(sha256: string) {
    if (payloads[sha256]) return;
    const reqRunId = runId;
    setLoadingPayload(sha256);
    setError(null);
    try {
      const res = await fetchEvidencePayload(reqRunId, sha256);
      if (activeRunIdRef.current !== reqRunId) return;
      setPayloads((prev) => ({ ...prev, [sha256]: res }));
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      handleApiError(err);
    } finally {
      if (activeRunIdRef.current === reqRunId) {
        setLoadingPayload(null);
      }
    }
  }

  async function handlePreviewOutput(relPath: string) {
    const reqRunId = runId;
    setError(null);
    try {
      const res = await fetchEvidenceOutputPreview(reqRunId, relPath);
      if (activeRunIdRef.current !== reqRunId) return;
      setOutputPreview(res);
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      handleApiError(err);
    }
  }

  async function handleCopyMlflow() {
    const reqRunId = runId;
    setCopyingMlflow(true);
    setError(null);
    try {
      const res = await exportRunToMlflow(reqRunId, mlflowLevel);
      if (activeRunIdRef.current !== reqRunId) return;
      setMlflowRes(res);
    } catch (err) {
      if (activeRunIdRef.current !== reqRunId) return;
      handleApiError(err);
    } finally {
      if (activeRunIdRef.current === reqRunId) {
        setCopyingMlflow(false);
      }
    }
  }

  const handleLoadReplay = useCallback(
    async (level: VisibilityLevel) => {
      const reqRunId = runId;
      const seq = ++replaySeqRef.current;
      replayAttemptedRef.current = `${reqRunId}::${level}`;
      setReplayLevel(level);
      setLoadingReplay(true);
      setReplayError(null);
      setError(null);
      try {
        const res = await fetchEvidenceReplay(reqRunId, level);
        if (activeRunIdRef.current !== reqRunId || replaySeqRef.current !== seq) return;
        setReplayRes(res);
      } catch (err) {
        if (activeRunIdRef.current !== reqRunId || replaySeqRef.current !== seq) return;
        setReplayError(err instanceof Error ? err.message : "Replay failed.");
        handleApiError(err);
      } finally {
        if (activeRunIdRef.current === reqRunId && replaySeqRef.current === seq) {
          setLoadingReplay(false);
        }
      }
    },
    [runId, handleApiError],
  );

  useEffect(() => {
    const attemptKey = `${runId}::${replayLevel}`;
    if (
      tab === "replay" &&
      data &&
      data.run.run_id === runId &&
      !replayRes &&
      !loadingReplay &&
      replayAttemptedRef.current !== attemptKey
    ) {
      void handleLoadReplay(replayLevel);
    }
  }, [tab, data, runId, replayRes, loadingReplay, replayLevel, handleLoadReplay]);

  const run = data?.run;
  const allowedMlflowLevels = data ? allowedMlflowLevelsFor(data.mlflow_level, data.has_bodies_access) : [];

  return (
    <div className="space-y-6">
      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}

      {data && run && (
        <>
          <div className="flex flex-wrap items-start justify-between gap-4 rounded-xl border border-slate-800 bg-slate-900 p-6">
            <div className="space-y-1.5">
              <div className="flex flex-wrap items-center gap-2 text-xs">
                <span
                  className={`rounded px-2 py-0.5 font-medium ${
                    run.status === "completed"
                      ? "bg-emerald-950/80 text-emerald-300"
                      : "bg-rose-950/80 text-rose-300"
                  }`}
                >
                  {run.status}
                </span>
                {run.run_kind && run.run_kind !== "agent" && (
                  <span className="rounded bg-amber-950/80 px-2 py-0.5 font-mono text-amber-300">
                    kind: {run.run_kind}
                  </span>
                )}
                {run.mode && <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-300">mode: {run.mode}</span>}
                {run.surface && (
                  <span className="rounded bg-cyan-950/80 px-2 py-0.5 font-mono text-cyan-300">
                    surface: {run.surface}
                  </span>
                )}
                {run.session_id && (
                  <span className="rounded bg-indigo-950/80 px-2 py-0.5 font-mono text-indigo-300">
                    session: {run.session_id}
                  </span>
                )}
                {run.model && <span className="font-mono text-slate-400">{run.model}</span>}
                <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-slate-300">
                  {data.events.length} events &middot; {data.spans.length} spans
                </span>
              </div>
              <h1 className="font-mono text-xl font-semibold text-white">
                {run.run_id}
                <HelpTip
                  title="Run Evidence Workspace"
                  body="Inspect hash-chained events, span waterfall, broker access decisions, pinned inputs/outputs, telemetry governance, cryptographic verification, and policy-filtered replay for this run."
                  uri="run://org/domain/env/project/experiment/<run_id>"
                  docPath="nouns-and-uris.html"
                />
              </h1>
              <div className="flex flex-wrap gap-3 text-xs text-slate-400">
                {run.project_uri && (
                  <button
                    type="button"
                    onClick={() => onNavigate(appUriToPath(run.project_uri!))}
                    className="text-sky-300 hover:underline"
                  >
                    Project: {shortName(run.project_uri)}
                  </button>
                )}
                {run.app_uri && (
                  <button
                    type="button"
                    onClick={() => onNavigate(userAppUriToPath(run.app_uri!))}
                    className="text-emerald-300 hover:underline"
                  >
                    App: {shortName(run.app_uri)}
                  </button>
                )}
                {run.experiment_id && (
                  <button
                    type="button"
                    onClick={() => onNavigate(expUriToPath(`experiment://${run.experiment_id}`))}
                    className="text-indigo-300 hover:underline"
                  >
                    Experiment: {shortName(run.experiment_id)}
                  </button>
                )}
                <span>actor: {run.actor || "—"}</span>
                <span>started: {run.started_at || "—"}</span>
              </div>
            </div>

            <div className="flex flex-wrap gap-2">
              <button
                type="button"
                onClick={() => setShowRunStream((v) => !v)}
                className="rounded-lg border border-slate-700 px-3 py-2 text-xs font-medium text-slate-200 hover:border-indigo-500"
              >
                {showRunStream ? "Hide SSE Feed" : "Stream / Replay SSE"}
              </button>
              <button
                type="button"
                disabled={run.run_kind === "dag"}
                title={
                  run.run_kind === "dag"
                    ? "DAG coordinator runs cannot be re-run as a single RunFile; re-run the sweep from Experiments."
                    : "Reproduce or tweak this run in the Run Launcher"
                }
                onClick={() => void handlePrepareRerun()}
                className="rounded-lg border border-emerald-700 bg-emerald-950/60 px-3 py-2 text-xs font-medium text-emerald-200 hover:bg-emerald-900/70 disabled:cursor-not-allowed disabled:opacity-40"
              >
                Reproduce / Re-run
              </button>
              <button
                type="button"
                disabled={verifying}
                onClick={() => void handleVerify()}
                className="rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
              >
                {verifying ? "Verifying..." : "Verify Evidence"}
              </button>
            </div>
          </div>

          {showRunStream && (
            <LiveFeedPanel
              title={`SSE Feed for ${run.run_id}`}
              streamUrl={`/api/v1/runs/${encodeURIComponent(run.run_id)}/events?level=${data.has_bodies_access ? "bodies" : "usage"}`}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
              onClose={() => setShowRunStream(false)}
            />
          )}

          {showLauncher && (
            <RunLauncher
              key={launcherKey}
              initial={launcherInitial ?? undefined}
              defaultOrg={defaultOrg}
              defaultActor={defaultActor}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
              onClose={() => setShowLauncher(false)}
            />
          )}

          {/* Seven-Tab Evidence Navigation */}
          <div className="flex flex-wrap gap-1.5 border-b border-slate-800 pb-3 text-xs">
            {TABS.map((t) => (
              <button
                key={t.id}
                type="button"
                onClick={() => {
                  setTab(t.id);
                  onNavigate(runPath(runId, t.id));
                }}
                className={`rounded-lg px-3 py-1.5 font-medium transition ${
                  tab === t.id
                    ? "bg-indigo-600 text-white"
                    : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                }`}
              >
                {t.label}
              </button>
            ))}
          </div>

          {/* TAB 1: Overview & Verification */}
          {tab === "overview" && (
            <div className="space-y-4">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <h2 className="text-sm font-semibold text-white">
                  Cryptographic &amp; Zero-Trust Bundle Verification
                  <HelpTip
                    title="verify_run()"
                    body="Verifies the SHA-256 event hash chain, payload digests, output artifacts, and optionally compares local evidence against the committed pinned_bundle in provcat."
                    docPath="provevi.html"
                  />
                </h2>
                <div className="mt-3 flex flex-wrap items-center gap-3">
                  <input
                    value={bundleUri}
                    onChange={(e) => setBundleUri(e.target.value)}
                    placeholder="Optional external --bundle URI (e.g. run://org/domain/env/project/experiment/run-...)"
                    className="min-w-72 flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                  />
                  <label className="flex items-center gap-2 text-slate-300">
                    <input
                      type="checkbox"
                      checked={requireBundle}
                      onChange={(e) => setRequireBundle(e.target.checked)}
                    />
                    --require-bundle
                  </label>
                  <button
                    type="button"
                    disabled={verifying}
                    onClick={() => void handleVerify()}
                    className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                  >
                    {verifying ? "Checking..." : "Run verify_run()"}
                  </button>
                </div>
                {verifyRes && (
                  <div
                    className={`mt-4 rounded-lg border p-4 ${
                      verifyRes.ok
                        ? "border-emerald-800 bg-emerald-950/40 text-emerald-200"
                        : "border-rose-800 bg-rose-950/40 text-rose-200"
                    }`}
                  >
                    <p className="font-semibold">
                      {verifyRes.ok
                        ? "Verified: hash chain, outputs, bundle and pinned experiment match."
                        : `Verification failed (${verifyRes.problems.length} issue${verifyRes.problems.length === 1 ? "" : "s"}).`}
                    </p>
                    {verifyRes.experiment && (
                      <p className="mt-1 font-mono text-[11px] opacity-90">experiment pin: {verifyRes.experiment}</p>
                    )}
                    {verifyRes.pinned && (
                      <p className="mt-0.5 font-mono text-[11px] opacity-90">bundle pin: {verifyRes.pinned}</p>
                    )}
                    {verifyRes.problems.length > 0 && (
                      <ul className="mt-2 list-inside list-disc space-y-1 font-mono text-[11px]">
                        {verifyRes.problems.map((p, i) => (
                          <li key={i}>{p}</li>
                        ))}
                      </ul>
                    )}
                  </div>
                )}
              </section>

              <div className="grid gap-4 lg:grid-cols-2">
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                  <h2 className="text-sm font-semibold text-white">
                    Run Metadata
                    <HelpTip
                      title="Run Identity & Scope"
                      body="Records org, domain, env, owning project, optional app, experiment pin, agent spec SHA-256, and committed pinned_bundle URI."
                      uri="run://org/domain/env/project/experiment/<run_id>"
                      docPath="nouns-and-uris.html"
                    />
                  </h2>
                  <dl className="mt-3 grid grid-cols-2 gap-x-4 gap-y-2 font-mono text-[11px]">
                    <dt className="text-slate-400">org / domain / env</dt>
                    <dd className="text-slate-200">
                      {run.org || "—"} / {run.domain || "—"} / {run.env || "—"}
                    </dd>
                    <dt className="text-slate-400">agent / backend</dt>
                    <dd className="text-slate-200">
                      {run.agent_id || run.agent || "—"} ({run.backend || "—"})
                    </dd>
                    <dt className="text-slate-400">spec_sha256</dt>
                    <dd className="truncate text-slate-200">{run.spec_sha256 || "—"}</dd>
                    <dt className="text-slate-400">experiment_pin</dt>
                    <dd className="truncate text-indigo-300">{run.experiment_pin || "—"}</dd>
                    <dt className="text-slate-400">pinned_bundle</dt>
                    <dd className="truncate text-slate-200">{run.pinned_bundle || "—"}</dd>
                    <dt className="text-slate-400">ended_at</dt>
                    <dd className="text-slate-200">{run.ended_at || "—"}</dd>
                  </dl>
                </section>

                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                  <h2 className="text-sm font-semibold text-white">
                    Run Lineage Tree
                    <HelpTip
                      title="Parent & Child Runs"
                      body="Shows parent_run (for DAG steps, judge runs, or re-runs) and authorized child runs spawned by this run."
                      docPath="provevi-design.html"
                    />
                  </h2>
                  <div className="mt-3 space-y-2">
                    <p className="text-slate-400">
                      Parent run:{" "}
                      {run.parent_run ? (
                        <button
                          type="button"
                          onClick={() => onNavigate(runPath(run.parent_run!))}
                          className="font-mono text-indigo-300 hover:underline"
                        >
                          {run.parent_run}
                        </button>
                      ) : (
                        <span className="font-mono text-slate-500">none (root run)</span>
                      )}
                    </p>
                    <div>
                      <p className="text-slate-400">Child runs ({data.child_runs.length}):</p>
                      {data.child_runs.length === 0 ? (
                        <p className="mt-1 text-slate-500">No child runs linked to this run.</p>
                      ) : (
                        <ul className="mt-1.5 space-y-1 font-mono">
                          {data.child_runs.map((child) => (
                            <li key={child.run_id} className="flex items-center justify-between gap-2">
                              <button
                                type="button"
                                onClick={() => onNavigate(runPath(child.run_id))}
                                className="text-indigo-300 hover:underline"
                              >
                                {child.run_id}
                              </button>
                              <span className="text-slate-400">{child.status}</span>
                            </li>
                          ))}
                        </ul>
                      )}
                    </div>
                  </div>
                </section>
              </div>
            </div>
          )}

          {/* TAB 2: Event Timeline & Payloads */}
          {tab === "events" && (
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <div className="flex items-center justify-between">
                <h2 className="text-sm font-semibold text-white">
                  Event Timeline ({data.events.length})
                  <HelpTip
                    title="Hash-Chained Evidence Events"
                    body="Immutable sequence of events linking inputs, broker grants, model calls, tool calls, and outputs. Payload bodies require evidence.bodies permission."
                    docPath="provevi.html"
                  />
                </h2>
                <span className="text-slate-400">
                  Bodies access: {data.has_bodies_access ? "granted" : "restricted (usage only)"}
                </span>
              </div>
              <div className="mt-3 space-y-2">
                {data.events.map((ev) => {
                  const open = expandedSeq === ev.seq;
                  const payloadEntry = ev.payload ? payloads[ev.payload] : null;
                  return (
                    <div key={ev.seq} className="rounded-lg border border-slate-800 bg-slate-950/70">
                      <button
                        type="button"
                        onClick={() => setExpandedSeq(open ? null : ev.seq)}
                        className="flex w-full flex-wrap items-center justify-between gap-2 px-3 py-2 text-left font-mono hover:bg-slate-900/70"
                      >
                        <div className="flex items-center gap-2">
                          <span className="text-slate-500">#{ev.seq}</span>
                          <span className="text-indigo-300">{ev.type}</span>
                          <span className="text-slate-400">{ev.component || "—"}</span>
                          {ev.payload && (
                            <span className="rounded bg-indigo-950/80 px-1.5 py-0.5 text-[10px] text-indigo-300">
                              payload
                            </span>
                          )}
                        </div>
                        <span className="text-[11px] text-slate-500">{ev.time}</span>
                      </button>
                      {open && (
                        <div className="space-y-3 border-t border-slate-800 p-3 font-mono text-[11px]">
                          <div className="grid gap-1 text-slate-400 sm:grid-cols-2">
                            <span>confidence: {ev.confidence}</span>
                            <span>prev: {ev.prev ? ev.prev.slice(0, 16) : "genesis"}</span>
                            {ev.refs.length > 0 && <span className="sm:col-span-2">refs: {ev.refs.join(", ")}</span>}
                          </div>
                          <div>
                            <p className="mb-1 text-slate-400">Event data:</p>
                            <pre className="max-h-60 overflow-auto rounded bg-slate-900 p-2 text-slate-200">
                              {JSON.stringify(ev.full_data ?? ev.data, null, 2)}
                            </pre>
                          </div>
                          {ev.payload && (
                            <div className="space-y-2">
                              <div className="flex items-center justify-between">
                                <span className="text-slate-400">Payload SHA-256: {ev.payload}</span>
                                {data.has_bodies_access && !payloadEntry && (
                                  <button
                                    type="button"
                                    disabled={loadingPayload === ev.payload}
                                    onClick={() => void handleFetchPayload(ev.payload!)}
                                    className="rounded border border-indigo-700 bg-indigo-950/70 px-2.5 py-1 text-indigo-200 hover:bg-indigo-900"
                                  >
                                    {loadingPayload === ev.payload ? "Loading..." : "Load Verified Payload"}
                                  </button>
                                )}
                              </div>
                              {payloadEntry && (
                                <pre className="max-h-72 overflow-auto rounded border border-indigo-900/60 bg-slate-900 p-2 text-emerald-200">
                                  {typeof payloadEntry.content === "string"
                                    ? payloadEntry.content
                                    : JSON.stringify(payloadEntry.content, null, 2)}
                                </pre>
                              )}
                            </div>
                          )}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            </section>
          )}

          {/* TAB 3: Span Waterfall */}
          {tab === "spans" && (
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <div className="flex items-center justify-between">
                <h2 className="text-sm font-semibold text-white">
                  Span Waterfall ({data.spans.length} spans)
                  <HelpTip
                    title="Execution Span Waterfall"
                    body="Visual timing breakdown of model calls, tool invocations, and OTLP spans reconstructed from evidence events."
                    docPath="provevi.html"
                  />
                </h2>
                <span className="font-mono text-slate-400">Total trace: {data.total_duration_ms.toFixed(1)} ms</span>
              </div>
              {data.spans.length === 0 ? (
                <p className="mt-3 text-slate-500">No traced spans recorded for this run.</p>
              ) : (
                <div className="mt-4 space-y-2">
                  {data.spans.map((sp) => {
                    const total = Math.max(data.total_duration_ms, 1);
                    const leftPct = Math.min(98, (sp.offset_ms / total) * 100);
                    const widthPct = Math.max(2, Math.min(100 - leftPct, (sp.duration_ms / total) * 100));
                    return (
                      <div key={sp.span_id} className="rounded-lg border border-slate-800 bg-slate-950/70 p-2.5">
                        <div className="flex flex-wrap items-center justify-between gap-2 font-mono text-[11px]">
                          <div style={{ paddingLeft: `${sp.depth * 14}px` }} className="flex items-center gap-2">
                            <span className="text-indigo-300">{sp.name}</span>
                            <span className="text-slate-500">{sp.library}</span>
                            {sp.model && <span className="rounded bg-slate-800 px-1.5 text-slate-200">{sp.model}</span>}
                            {sp.tool && <span className="rounded bg-amber-950/70 px-1.5 text-amber-200">{sp.tool}</span>}
                          </div>
                          <div className="flex items-center gap-3 text-slate-400">
                            {sp.input_tokens !== null && (
                              <span>
                                tokens: {sp.input_tokens} in / {sp.output_tokens ?? 0} out
                              </span>
                            )}
                            {sp.first_token_ms !== null && <span>ttft: {sp.first_token_ms} ms</span>}
                            <span className="text-slate-200">{sp.duration_ms.toFixed(1)} ms</span>
                          </div>
                        </div>
                        <div className="mt-2 h-2 w-full rounded bg-slate-900">
                          <div
                            className="h-2 rounded bg-indigo-500"
                            style={{ marginLeft: `${leftPct}%`, width: `${widthPct}%` }}
                          />
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}
            </section>
          )}

          {/* TAB 4: Access Log */}
          {tab === "access" && (
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <h2 className="text-sm font-semibold text-white">
                Access Decisions ({data.access.length})
                <HelpTip
                  title="PermissionBroker Grants & Denials"
                  body="Every input read, catalog resolution, and policy decision recorded by the broker with grant_id and policy name."
                  docPath="provrun.html"
                />
              </h2>
              {data.access.length === 0 ? (
                <p className="mt-3 text-slate-500">No access decisions recorded.</p>
              ) : (
                <div className="mt-3 overflow-x-auto">
                  <table className="w-full text-left">
                    <thead>
                      <tr className="border-b border-slate-800 text-slate-400">
                        <th className="py-2 pr-3 font-medium">Seq</th>
                        <th className="px-2 py-2 font-medium">Decision</th>
                        <th className="px-2 py-2 font-medium">Mode</th>
                        <th className="px-2 py-2 font-medium">Grant / Policy</th>
                        <th className="px-2 py-2 font-medium">URI</th>
                        <th className="px-2 py-2 font-medium">Reason</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/70 font-mono text-[11px]">
                      {data.access.map((a, idx) => (
                        <tr key={`${a.seq}-${idx}`}>
                          <td className="py-2 pr-3 text-slate-500">{a.seq}</td>
                          <td className="px-2 py-2">
                            <span
                              className={`rounded px-1.5 py-0.5 ${
                                a.decision === "granted" || a.decision === "grant"
                                  ? "bg-emerald-950/80 text-emerald-300"
                                  : "bg-rose-950/80 text-rose-300"
                              }`}
                            >
                              {a.decision}
                            </span>
                          </td>
                          <td className="px-2 py-2 text-slate-300">{a.mode || "—"}</td>
                          <td className="px-2 py-2 text-slate-400">
                            {a.grant_id || "—"} {a.policy ? `(${a.policy})` : ""}
                          </td>
                          <td className="break-all px-2 py-2 text-indigo-300">{a.uri}</td>
                          <td className="px-2 py-2 font-sans text-slate-400">{a.reason || "—"}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          )}

          {/* TAB 5: Inputs & Outputs */}
          {tab === "io" && (
            <div className="grid gap-4 lg:grid-cols-2">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <h2 className="text-sm font-semibold text-white">
                  Staged Inputs ({data.inputs.length})
                  <HelpTip
                    title="Pinned Input Snapshots"
                    body="Logical URIs resolved to immutable pinned versions and verified by SHA-256 before staging into the run folder."
                    docPath="overview.html"
                  />
                </h2>
                {data.inputs.length === 0 ? (
                  <p className="mt-3 text-slate-500">No staged inputs recorded.</p>
                ) : (
                  <ul className="mt-3 space-y-2">
                    {data.inputs.map((inp) => (
                      <li key={`${inp.seq}-${inp.uri}`} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                        <div className="flex items-center justify-between gap-2">
                          <button
                            type="button"
                            onClick={() => onNavigate(dataUriToPath(inp.uri))}
                            className="break-all text-left font-mono text-indigo-300 hover:underline"
                          >
                            {inp.uri}
                          </button>
                          <span
                            className={`shrink-0 rounded px-1.5 py-0.5 text-[10px] ${
                              inp.role === "paged"
                                ? "bg-amber-950/80 text-amber-300"
                                : inp.verified
                                  ? "bg-emerald-950/80 text-emerald-300"
                                  : "bg-slate-800 text-slate-400"
                            }`}
                          >
                            {inp.role === "paged" ? "paged" : inp.verified ? "input_verified" : "unverified"}
                          </span>
                        </div>
                        {inp.pinned && (
                          <p className="mt-1 break-all font-mono text-[11px] text-slate-400">pinned: {inp.pinned}</p>
                        )}
                        {inp.sha256 && (
                          <p className="mt-0.5 font-mono text-[11px] text-slate-500">
                            sha256: {inp.sha256.slice(0, 16)} &middot; path: {inp.agent_path || "—"}
                          </p>
                        )}
                      </li>
                    ))}
                  </ul>
                )}
              </section>

              <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <h2 className="text-sm font-semibold text-white">
                  Output Artifacts ({data.outputs.length})
                  <HelpTip
                    title="Committed Output Artifacts"
                    body="Files written to output/ by the agent, hashed and committed with the run bundle. Previews fall back cleanly to pinned_bundle when local files moved."
                    docPath="overview.html"
                  />
                </h2>
                {data.outputs.length === 0 ? (
                  <p className="text-slate-500">No output artifacts recorded.</p>
                ) : (
                  <ul className="space-y-2">
                    {data.outputs.map((out) => (
                      <li key={`${out.seq}-${out.path}`} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <span className="font-mono text-slate-200">{out.path}</span>
                          <div className="flex items-center gap-2">
                            {out.available && out.rel_path && (
                              <>
                                <button
                                  type="button"
                                  onClick={() => void handlePreviewOutput(out.rel_path!)}
                                  className="rounded border border-indigo-700 px-2 py-0.5 text-[11px] text-indigo-300 hover:bg-indigo-950"
                                >
                                  Preview
                                </button>
                                <a
                                  href={evidenceOutputDownloadUrl(runId, out.rel_path)}
                                  className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:border-slate-500"
                                >
                                  Download
                                </a>
                              </>
                            )}
                          </div>
                        </div>
                        <p className="mt-1 font-mono text-[11px] text-slate-400">
                          size: {out.size ?? "—"} bytes &middot; sha256: {out.sha256 ? out.sha256.slice(0, 16) : "—"}
                        </p>
                      </li>
                    ))}
                  </ul>
                )}
                {outputPreview && (
                  <div className="rounded-lg border border-indigo-900/70 bg-slate-950 p-3">
                    <p className="font-mono text-[11px] text-indigo-300">
                      Preview: {outputPreview.path} ({outputPreview.size} bytes{outputPreview.truncated ? ", truncated" : ""})
                    </p>
                    <pre className="mt-2 max-h-64 overflow-auto whitespace-pre-wrap font-mono text-[11px] text-slate-200">
                      {outputPreview.is_text ? outputPreview.text : "(binary artifact; use Download)"}
                    </pre>
                  </div>
                )}
              </section>
            </div>
          )}

          {/* TAB 6: Telemetry Governance & MLflow Export */}
          {tab === "telemetry" && (
            <div className="space-y-4 text-xs">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">
                  Active Telemetry Policy &amp; Environment
                  <HelpTip
                    title="Telemetry Governance"
                    body="Records the active operator telemetry policy SHA-256, approved destinations, visibility levels, and any blocked export attempts."
                    docPath="provrun.html"
                  />
                </h2>
                <dl className="mt-3 grid gap-2 font-mono text-[11px] sm:grid-cols-2">
                  <div>
                    <dt className="text-slate-400">Policy SHA-256</dt>
                    <dd className="truncate text-indigo-300">{data.telemetry.policy_sha256 || "—"}</dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">Policy Source</dt>
                    <dd className="text-slate-200">{data.telemetry.policy_source || "—"}</dd>
                  </div>
                  <div className="sm:col-span-2">
                    <dt className="text-slate-400">Approved Destinations ({data.telemetry.destinations.length})</dt>
                    <dd className="mt-1 text-slate-200">
                      <pre className="max-h-40 overflow-auto rounded bg-slate-950 p-2">
                        {JSON.stringify(
                          { destinations: data.telemetry.destinations, live: data.telemetry.live },
                          null,
                          2,
                        )}
                      </pre>
                    </dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">Sanitized Env Variables</dt>
                    <dd className="mt-1 text-slate-300">
                      <pre className="max-h-32 overflow-auto rounded bg-slate-950 p-2">
                        {JSON.stringify(data.telemetry.variables, null, 2)}
                      </pre>
                    </dd>
                  </div>
                  <div>
                    <dt className="text-slate-400">Overridden / Redirect Variables</dt>
                    <dd className="mt-1 text-slate-300">
                      <pre className="max-h-32 overflow-auto rounded bg-slate-950 p-2">
                        {JSON.stringify(
                          { overridden: data.telemetry.overridden, redirects: data.telemetry.redirects },
                          null,
                          2,
                        )}
                      </pre>
                    </dd>
                  </div>
                </dl>
              </section>

              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">
                  Blocked Routes ({data.telemetry.blocked_events.length}) &amp; Problems (
                  {data.telemetry.problem_events.length})
                </h2>
                {data.telemetry.blocked_events.length === 0 && data.telemetry.problem_events.length === 0 ? (
                  <p className="mt-2 text-slate-500">No blocked telemetry attempts or problems recorded.</p>
                ) : (
                  <pre className="mt-2 max-h-48 overflow-auto rounded bg-slate-950 p-3 font-mono text-[11px] text-amber-200">
                    {JSON.stringify(
                      {
                        blocked: data.telemetry.blocked_events,
                        problems: data.telemetry.problem_events,
                      },
                      null,
                      2,
                    )}
                  </pre>
                )}
              </section>

              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div>
                    <h2 className="text-sm font-semibold text-white">
                      Copy Verified Run to MLflow
                      <HelpTip
                        title="Policy-Gated MLflow Export"
                        body="Copies a verified run to the server-configured MLflow destination capped at the configured visibility ceiling (names, usage, or bodies)."
                        docPath="provevi.html"
                      />
                    </h2>
                    <p className="mt-1 text-slate-400">
                      {data.mlflow_available
                        ? `Server MLflow destination configured (max level: ${data.mlflow_level}).`
                        : "No MLflow destination configured on this server (pass --mlflow-tracking-uri to enable)."}
                    </p>
                  </div>
                  {data.mlflow_available && (
                    <div className="flex items-center gap-2">
                      <select
                        aria-label="MLflow export level"
                        value={mlflowLevel}
                        onChange={(e) => setMlflowLevel(e.target.value as VisibilityLevel)}
                        className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white"
                      >
                        {allowedMlflowLevels.map((lvl) => (
                          <option key={lvl} value={lvl}>
                            {lvl}
                          </option>
                        ))}
                      </select>
                      <button
                        type="button"
                        disabled={copyingMlflow}
                        onClick={() => void handleCopyMlflow()}
                        className="rounded-lg bg-indigo-600 px-3.5 py-1.5 font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                      >
                        {copyingMlflow ? "Copying..." : "Copy to MLflow"}
                      </button>
                    </div>
                  )}
                </div>
                {mlflowRes && (
                  <div className="mt-3 rounded-lg border border-emerald-800 bg-emerald-950/40 p-3 font-mono text-[11px] text-emerald-200">
                    Copied to {mlflowRes.tracking_uri} &middot; mlflow_run_id: {mlflowRes.mlflow_run_id} &middot;
                    trace_id: {mlflowRes.trace_id || "none"} &middot; spans: {mlflowRes.spans}
                  </div>
                )}
              </section>
            </div>
          )}

          {/* TAB 7: Policy-Filtered Replay */}
          {tab === "replay" && (
            <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 className="text-sm font-semibold text-white">
                    Policy-Filtered Replay Preview
                    <HelpTip
                      title="Evidence Replay"
                      body="Replays the run's hash-chained events and model answers at names, usage, or bodies visibility. Sealed runs verify against local disk or the committed pinned_bundle; open runs display an unverified preview banner."
                      docPath="provevi.html"
                    />
                  </h2>
                  <p className="text-slate-400">
                    Verified via <span className="font-mono">provevi.live.replay()</span> at the selected visibility
                    level.
                  </p>
                </div>
                <div className="flex items-center gap-1.5">
                  {(["names", "usage", "bodies"] as const).map((lvl) => (
                    <button
                      key={lvl}
                      type="button"
                      disabled={loadingReplay || (lvl === "bodies" && !data.has_bodies_access)}
                      onClick={() => void handleLoadReplay(lvl)}
                      className={`rounded-lg px-3 py-1 font-mono ${
                        replayLevel === lvl
                          ? "bg-indigo-600 text-white"
                          : "border border-slate-700 bg-slate-950 text-slate-300 hover:border-slate-500 disabled:opacity-40"
                      }`}
                    >
                      {lvl}
                    </button>
                  ))}
                  <button
                    type="button"
                    disabled={loadingReplay}
                    onClick={() => void handleLoadReplay(replayLevel)}
                    className="rounded-lg border border-slate-700 px-2.5 py-1 text-slate-300 hover:border-indigo-500 hover:text-white disabled:opacity-40"
                  >
                    Retry
                  </button>
                </div>
              </div>
              {replayError && (
                <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-3 py-2 text-rose-200">
                  {replayError}
                </div>
              )}
              {replayRes?.unsealed && replayRes.warning && (
                <div className="rounded-lg border border-amber-700/80 bg-amber-950/50 px-3 py-2 text-amber-200">
                  {replayRes.warning}
                </div>
              )}
              {loadingReplay && <p className="text-slate-400">Verifying and replaying run...</p>}
              {replayRes && (
                <div className="space-y-2">
                  <p className="font-mono text-[11px] text-slate-400">
                    Showing {replayRes.items.length} of {replayRes.total} items at level &ldquo;{replayRes.level}
                    &rdquo;.
                  </p>
                  <pre className="max-h-96 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-[11px] text-slate-200">
                    {JSON.stringify(replayRes.items, null, 2)}
                  </pre>
                </div>
              )}
            </section>
          )}
        </>
      )}
    </div>
  );
}
