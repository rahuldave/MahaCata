import { useCallback, useEffect, useRef, useState } from "react";
import {
  ApiError,
  evidenceOutputDownloadUrl,
  exportRunToMlflow,
  fetchEvidenceOutputPreview,
  fetchEvidencePayload,
  fetchEvidenceReplay,
  fetchEvidenceWorkspace,
  fetchExecutionSteer,
  fetchRerunSpec,
  fetchWaitDetail,
  fetchWaits,
  postExecutionSteer,
  resolveWait,
  verifyRunEvidence,
} from "../api";
import type {
  EvidenceMlflowResponse,
  EvidenceOutputPreviewResponse,
  EvidencePayloadResponse,
  EvidenceReplayResponse,
  EvidenceVerifyResponse,
  EvidenceWorkspaceResponse,
  SteerRecord,
  WaitConflictDetail,
  WaitDetailResponse,
} from "../types";
import { mergeResolvedWait, parseConflictReceipt, receiptFromWait, waitStatusBadgeClass } from "../uiDocModel";
import { appUriToPath, dataUriToPath, expUriToPath, normalizeRunTab, runPath, userAppUriToPath, waitPath } from "../urlState";
import { waitEventsBus } from "../waitEventsBus";
import { HelpTip } from "./HelpTip";
import { LiveFeedPanel } from "./LiveFeedPanel";
import { RunLauncher, type RunLauncherInitial } from "./RunLauncher";
import { UiDocRenderer } from "./UiDocRenderer";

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

function isPlainRecord(val: unknown): val is Record<string, unknown> {
  return typeof val === "object" && val !== null && !Array.isArray(val);
}

function asText(val: unknown, fallback = "—"): string {
  return typeof val === "string" && val.length > 0 ? val : fallback;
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

  // Inline HITL wait card + steering for parked/active execution linked to this run
  const [inlineWait, setInlineWait] = useState<WaitDetailResponse | null>(null);
  const [inlineReceipt, setInlineReceipt] = useState<WaitConflictDetail | null>(null);
  const [inlineSubmittingWaitId, setInlineSubmittingWaitId] = useState<string | null>(null);
  const [inlineNotice, setInlineNotice] = useState<string | null>(null);
  const [inlineSteers, setInlineSteers] = useState<SteerRecord[]>([]);
  const [inlineSteerDraft, setInlineSteerDraft] = useState("");
  const [inlineSteeringExecId, setInlineSteeringExecId] = useState<string | null>(null);

  const inlineSubmitting = Boolean(inlineWait && inlineSubmittingWaitId === inlineWait.wait.wait_id);
  const inlineSteering = Boolean(inlineWait && inlineSteeringExecId === inlineWait.wait.execution_id);

  // Tab 1: verification + external bundle + runtime inventory
  const [bundleUri, setBundleUri] = useState("");
  const [requireBundle, setRequireBundle] = useState(false);
  const [verifyRes, setVerifyRes] = useState<EvidenceVerifyResponse | null>(null);
  const [verifying, setVerifying] = useState(false);
  const [invExpanded, setInvExpanded] = useState(true);
  const [invPkgFilter, setInvPkgFilter] = useState("");
  const [invExeFilter, setInvExeFilter] = useState("");

  // Tab 2: expanded event + code execution turns + payloads cache
  const [expandedSeq, setExpandedSeq] = useState<number | null>(null);
  const [expandedTurnKey, setExpandedTurnKey] = useState<string | null>(null);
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
    setInvExpanded(true);
    setInvPkgFilter("");
    setInvExeFilter("");
    setExpandedSeq(null);
    setExpandedTurnKey(null);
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
    setInlineWait(null);
    setInlineReceipt(null);
    setInlineNotice(null);
    setInlineSteers([]);
    setInlineSteerDraft("");
    inlineRunGenRef.current += 1;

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

  const linkedExecutionId = data?.run.execution_id ?? null;
  const inlineWaitRef = useRef<WaitDetailResponse | null>(null);
  inlineWaitRef.current = inlineWait;
  const inlineWaitReqSeqRef = useRef<number>(0);
  const inlineRunGenRef = useRef<number>(0);

  // Load any active HITL wait linked to this run / execution and subscribe via AppShell's single wait SSE bus.
  useEffect(() => {
    if (!data?.run) return;
    let alive = true;
    let refreshTimer: number | null = null;

    const loadInlineWait = async () => {
      const reqSeq = ++inlineWaitReqSeqRef.current;
      try {
        const list = await fetchWaits({
          status: "active",
          execution_id: linkedExecutionId || undefined,
          limit: 50,
        });
        if (!alive || inlineWaitReqSeqRef.current !== reqSeq) return;
        const match = list.waits.find(
          (w) => (linkedExecutionId && w.execution_id === linkedExecutionId) || w.run_id === runId,
        );
        if (!match) {
          setInlineWait((prev) => (prev && prev.wait.status !== "active" ? prev : null));
          return;
        }
        const det = await fetchWaitDetail(match.wait_id);
        if (!alive || inlineWaitReqSeqRef.current !== reqSeq) return;
        setInlineWait(det);
        setInlineReceipt(receiptFromWait(det.wait));
        fetchExecutionSteer(det.wait.execution_id)
          .then((st) => {
            if (alive && inlineWaitReqSeqRef.current === reqSeq) setInlineSteers(st.messages);
          })
          .catch(() => {
            // optional steer inbox
          });
      } catch {
        // Executions/waits may be unconfigured for evidence-only deployments.
      }
    };

    const scheduleInlineRefresh = () => {
      if (!alive) return;
      if (refreshTimer !== null) window.clearTimeout(refreshTimer);
      refreshTimer = window.setTimeout(() => {
        refreshTimer = null;
        if (alive) void loadInlineWait();
      }, 150);
    };

    void loadInlineWait();

    const unsub = waitEventsBus.subscribe((ev) => {
      if (!alive) return;
      if (linkedExecutionId && ev.execution_id && ev.execution_id !== linkedExecutionId) {
        return;
      }
      if (ev.event_type === "wait_opened" || ev.event_type === "resync") {
        scheduleInlineRefresh();
        return;
      }
      if (ev.event_type === "wait_resolved" || ev.event_type === "wait_expired") {
        const cur = inlineWaitRef.current;
        if (!cur || cur.wait.wait_id !== ev.wait_id) return;
        inlineWaitReqSeqRef.current += 1;
        const nextStatus =
          typeof ev.payload.status === "string"
            ? ev.payload.status
            : ev.event_type === "wait_expired"
              ? "timed_out"
              : "settled";
        const nextDec = typeof ev.payload.decision === "string" ? ev.payload.decision : null;
        setInlineReceipt({
          wait_id: cur.wait.wait_id,
          status: nextStatus,
          decision: nextDec,
          resolved_at: typeof ev.payload.resolved_at === "string" ? ev.payload.resolved_at : ev.created_at ?? null,
          message: `Updated live: wait ${cur.wait.wait_id} is now ${nextStatus}${nextDec ? ` (${nextDec})` : ""}.`,
        });
        setInlineWait((prev) =>
          prev && prev.wait.wait_id === ev.wait_id
            ? { ...prev, wait: { ...prev.wait, status: nextStatus, decision: nextDec } }
            : prev,
        );
      }
    });

    return () => {
      alive = false;
      unsub();
      if (refreshTimer !== null) window.clearTimeout(refreshTimer);
    };
  }, [data?.run, linkedExecutionId, runId]);

  async function handleInlineResolve(
    payload: Record<string, unknown>,
    decision?: "approved" | "rejected" | "answered",
  ) {
    if (!inlineWait) return;
    const reqRunId = runId;
    const runGen = inlineRunGenRef.current;
    const wid = inlineWait.wait.wait_id;
    setInlineSubmittingWaitId(wid);
    setError(null);
    setInlineNotice(null);
    try {
      const res = await resolveWait(wid, { decision, response: payload, resume: true });
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.wait_id !== wid
      ) {
        return;
      }
      inlineWaitReqSeqRef.current += 1;
      setInlineWait((prev) =>
        prev && prev.wait.wait_id === wid
          ? { ...prev, wait: mergeResolvedWait(prev.wait, res.wait), execution: res.execution ?? prev.execution }
          : prev,
      );
      setInlineReceipt(receiptFromWait(res.wait));
      setInlineNotice(
        `Resolved ${res.wait.wait_id} (${res.wait.status})${res.resumed ? " — execution queued to resume." : "."}`,
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.wait_id !== wid
      ) {
        return;
      }
      if (err instanceof ApiError && err.status === 409) {
        inlineWaitReqSeqRef.current += 1;
        setInlineReceipt(parseConflictReceipt(err.detail, err.message));
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to resolve wait.");
    } finally {
      setInlineSubmittingWaitId((cur) => (cur === wid ? null : cur));
    }
  }

  async function handleInlineCancelWait() {
    if (!inlineWait) return;
    const reqRunId = runId;
    const runGen = inlineRunGenRef.current;
    const wid = inlineWait.wait.wait_id;
    setInlineSubmittingWaitId(wid);
    setError(null);
    try {
      const res = await resolveWait(wid, { decision: "cancelled", resume: false });
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.wait_id !== wid
      ) {
        return;
      }
      inlineWaitReqSeqRef.current += 1;
      setInlineWait((prev) =>
        prev && prev.wait.wait_id === wid
          ? { ...prev, wait: mergeResolvedWait(prev.wait, res.wait), execution: res.execution ?? prev.execution }
          : prev,
      );
      setInlineReceipt(receiptFromWait(res.wait));
      setInlineNotice(`Cancelled wait ${res.wait.wait_id}.`);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.wait_id !== wid
      ) {
        return;
      }
      if (err instanceof ApiError && err.status === 409) {
        inlineWaitReqSeqRef.current += 1;
        setInlineReceipt(parseConflictReceipt(err.detail, err.message));
        return;
      }
      handleApiError(err);
    } finally {
      setInlineSubmittingWaitId((cur) => (cur === wid ? null : cur));
    }
  }

  async function handleInlineSteer() {
    if (!inlineWait || !inlineSteerDraft.trim()) return;
    const reqRunId = runId;
    const runGen = inlineRunGenRef.current;
    const eid = inlineWait.wait.execution_id;
    const text = inlineSteerDraft.trim();
    setInlineSteeringExecId(eid);
    setError(null);
    try {
      const res = await postExecutionSteer(eid, text);
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.execution_id !== eid
      ) {
        return;
      }
      inlineWaitReqSeqRef.current += 1;
      setInlineSteerDraft("");
      setInlineSteers((prev) => [...prev, res.steer]);
      setInlineNotice(`Queued steering message #${res.steer.seq}.`);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (
        activeRunIdRef.current !== reqRunId ||
        inlineRunGenRef.current !== runGen ||
        inlineWaitRef.current?.wait.execution_id !== eid
      ) {
        return;
      }
      handleApiError(err);
    } finally {
      setInlineSteeringExecId((cur) => (cur === eid ? null : cur));
    }
  }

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
        profilePin:
          typeof rf.run.profile_pin === "string"
            ? rf.run.profile_pin
            : typeof rf.profile_pin === "string"
              ? rf.profile_pin
              : (data?.run.profile_pin ?? undefined),
        evidenceMode:
          typeof rf.run.mode === "string"
            ? rf.run.mode
            : (data?.run.mode ?? undefined),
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
                      : run.status === "paused" || run.status === "waiting_human"
                        ? "bg-amber-950/80 text-amber-300"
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

          {inlineWait && (
            <section className="space-y-3 rounded-xl border border-amber-700/70 bg-slate-900 p-5 text-xs">
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-3">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="font-semibold text-amber-300">Action Required</span>
                  <span className="font-mono text-white">{inlineWait.wait.wait_id}</span>
                  <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300">
                    {inlineWait.wait.kind}
                  </span>
                  <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${waitStatusBadgeClass(inlineWait.wait.status)}`}>
                    {inlineWait.wait.status}
                  </span>
                </div>
                <a
                  href={waitPath(inlineWait.wait.wait_id)}
                  onClick={(e) => {
                    if (!e.metaKey && !e.ctrlKey && !e.shiftKey && e.button === 0) {
                      e.preventDefault();
                      onNavigate(waitPath(inlineWait.wait.wait_id));
                    }
                  }}
                  className="text-indigo-300 hover:underline"
                >
                  Open in Approvals &amp; Forms &rarr;
                </a>
              </div>
              {inlineNotice && (
                <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-3 py-2 text-emerald-200">
                  {inlineNotice}
                </div>
              )}
              <UiDocRenderer
                draftKey={inlineWait.wait.wait_id}
                surface="inline"
                ast={inlineWait.wait.ui_doc_ast}
                uiDocText={inlineWait.wait.ui_doc}
                schema={inlineWait.wait.response_schema}
                context={inlineWait.wait.context}
                runId={inlineWait.wait.run_id ?? run.run_id}
                promptText={inlineWait.wait.prompt_text}
                waitKind={inlineWait.wait.kind}
                bodiesRedacted={inlineWait.wait.bodies_redacted}
                submitting={inlineSubmitting}
                settledReceipt={inlineReceipt}
                onSubmit={handleInlineResolve}
                onCancelWait={inlineWait.wait.status === "active" ? handleInlineCancelWait : undefined}
                onAuthExpired={onAuthExpired}
              />
              {inlineWait.execution && !["completed", "failed", "cancelled"].includes(inlineWait.execution.status) && (
                <div className="flex flex-wrap items-center gap-2 border-t border-slate-800 pt-3">
                  <input
                    type="text"
                    value={inlineSteerDraft}
                    onChange={(e) => setInlineSteerDraft(e.target.value)}
                    placeholder={`Queue steering note (${inlineSteers.length} pending)...`}
                    className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none"
                  />
                  <button
                    type="button"
                    disabled={inlineSteering || !inlineSteerDraft.trim()}
                    onClick={() => void handleInlineSteer()}
                    className="rounded-lg border border-indigo-600 px-3 py-1.5 text-xs text-indigo-200 hover:bg-indigo-950 disabled:opacity-50"
                  >
                    {inlineSteering ? "Sending..." : "Steer"}
                  </button>
                </div>
              )}
            </section>
          )}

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

              {data.runtime_inventory && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <h2 className="text-sm font-semibold text-white">
                        Runtime &amp; Tool Inventory
                        <HelpTip
                          title="Verified runtime_inventory.json"
                          body="Hash-verified snapshot of OS, architecture, interpreters, installed packages, PATH executables, and staged /tools attached to sandbox_started. Full details require evidence.bodies."
                          docPath="provrun.html"
                        />
                      </h2>
                      {typeof data.runtime_inventory.inventory?.runtime_kind === "string" &&
                        data.runtime_inventory.inventory.runtime_kind && (
                          <span className="rounded bg-indigo-950/80 px-2 py-0.5 font-mono text-[11px] text-indigo-300">
                            {data.runtime_inventory.inventory.runtime_kind}
                          </span>
                        )}
                      {isPlainRecord(data.runtime_inventory.inventory) && (
                        <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-slate-300">
                          {asText(data.runtime_inventory.inventory.os)} /{" "}
                          {asText(data.runtime_inventory.inventory.arch)}
                        </span>
                      )}
                      {data.runtime_inventory.redacted && (
                        <span className="rounded bg-amber-950/80 px-2 py-0.5 font-mono text-[11px] text-amber-300">
                          redacted
                        </span>
                      )}
                      {!data.runtime_inventory.redacted && data.runtime_inventory.error && (
                        <span className="rounded bg-rose-950/80 px-2 py-0.5 font-mono text-[11px] text-rose-300">
                          error
                        </span>
                      )}
                      <span className="font-mono text-[11px] text-slate-500">
                        sha256: {asText(data.runtime_inventory.sha256, "").slice(0, 16) || "—"}
                      </span>
                    </div>
                    <button
                      type="button"
                      onClick={() => setInvExpanded((v) => !v)}
                      className="rounded border border-slate-700 px-2.5 py-1 text-[11px] text-slate-300 hover:border-slate-500"
                    >
                      {invExpanded ? "Collapse" : "Expand"}
                    </button>
                  </div>

                  {invExpanded && (
                    <div className="mt-4 space-y-4">
                      {data.runtime_inventory.redacted ? (
                        <div className="rounded-lg border border-amber-900/70 bg-amber-950/30 p-3 text-amber-200">
                          {data.runtime_inventory.error ? (
                            <>{asText(data.runtime_inventory.error)} </>
                          ) : (
                            <>
                              Full runtime inventory details require{" "}
                              <code className="font-mono">evidence.bodies</code> permission.{" "}
                            </>
                          )}
                          Recorded SHA-256:{" "}
                          <code className="font-mono">{asText(data.runtime_inventory.sha256)}</code>
                        </div>
                      ) : data.runtime_inventory.error ? (
                        <div className="rounded-lg border border-rose-900/70 bg-rose-950/30 p-3 text-rose-200">
                          Could not load runtime inventory: {asText(data.runtime_inventory.error, "unknown error")}
                        </div>
                      ) : (
                        isPlainRecord(data.runtime_inventory.inventory) &&
                        (() => {
                          const inv = data.runtime_inventory.inventory;
                          const allPkgs = Array.isArray(inv.packages)
                            ? inv.packages.filter(
                                (p): p is { ecosystem: string; name: string; version: string } =>
                                  isPlainRecord(p) &&
                                  typeof p.ecosystem === "string" &&
                                  typeof p.name === "string" &&
                                  typeof p.version === "string",
                              )
                            : [];
                          const pkgNeedle = invPkgFilter.trim().toLowerCase();
                          const filteredPkgs = allPkgs.filter(
                            (p) =>
                              !pkgNeedle ||
                              p.name.toLowerCase().includes(pkgNeedle) ||
                              p.version.toLowerCase().includes(pkgNeedle),
                          );
                          const allExes = Array.isArray(inv.path_executables)
                            ? inv.path_executables.filter((e): e is string => typeof e === "string")
                            : [];
                          const exeNeedle = invExeFilter.trim().toLowerCase();
                          const filteredExes = allExes.filter(
                            (e) => !exeNeedle || e.toLowerCase().includes(exeNeedle),
                          );
                          const interpEntries = isPlainRecord(inv.interpreters)
                            ? Object.entries(inv.interpreters).filter(
                                (entry): entry is [string, string | null] =>
                                  typeof entry[1] === "string" || entry[1] === null,
                              )
                            : [];
                          const imgSec = isPlainRecord(inv.image) ? inv.image : null;
                          const imgLineage = imgSec && isPlainRecord(imgSec.lineage) ? imgSec.lineage : null;
                          const codePkgSec = isPlainRecord(inv.code_pkg) ? inv.code_pkg : null;
                          return (
                            <>
                              <div className="grid gap-4 lg:grid-cols-2">
                                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
                                  <p className="font-semibold text-slate-200">Interpreters &amp; Provenance</p>
                                  <dl className="mt-2 grid grid-cols-2 gap-x-3 gap-y-1.5 font-mono text-[11px]">
                                    {interpEntries.map(([name, ver]) => (
                                      <div key={name} className="contents">
                                        <dt className="text-slate-400">{name}</dt>
                                        <dd className="truncate text-slate-200">{asText(ver)}</dd>
                                      </div>
                                    ))}
                                    {imgSec && (
                                      <>
                                        <dt className="text-slate-400">image.uri</dt>
                                        <dd className="truncate text-indigo-300">{asText(imgSec.uri)}</dd>
                                        <dt className="text-slate-400">image.digest</dt>
                                        <dd className="truncate text-slate-200">{asText(imgSec.digest)}</dd>
                                        <dt className="text-slate-400">image.image_id</dt>
                                        <dd className="truncate text-slate-200">{asText(imgSec.image_id)}</dd>
                                        {typeof imgLineage?.dockerfile === "string" && imgLineage.dockerfile && (
                                          <>
                                            <dt className="text-slate-400">dockerfile</dt>
                                            <dd className="truncate text-slate-200">{imgLineage.dockerfile}</dd>
                                          </>
                                        )}
                                        {typeof imgLineage?.base_image === "string" && imgLineage.base_image && (
                                          <>
                                            <dt className="text-slate-400">base_image</dt>
                                            <dd className="truncate text-slate-200">{imgLineage.base_image}</dd>
                                          </>
                                        )}
                                      </>
                                    )}
                                    {codePkgSec && (
                                      <>
                                        <dt className="text-slate-400">code_pkg.uri</dt>
                                        <dd className="truncate text-indigo-300">{asText(codePkgSec.uri)}</dd>
                                        <dt className="text-slate-400">code_pkg.lockfile</dt>
                                        <dd className="truncate text-slate-200">{asText(codePkgSec.lockfile)}</dd>
                                      </>
                                    )}
                                  </dl>
                                </div>

                                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
                                  <p className="font-semibold text-slate-200">Staged /tools Manifest</p>
                                  {isPlainRecord(inv.tools_manifest) ? (
                                    <pre className="mt-2 max-h-44 overflow-auto rounded bg-slate-900 p-2 font-mono text-[11px] text-slate-200">
                                      {JSON.stringify(inv.tools_manifest, null, 2)}
                                    </pre>
                                  ) : (
                                    <p className="mt-2 text-slate-500">No staged /tools manifest recorded.</p>
                                  )}
                                </div>
                              </div>

                              <div className="grid gap-4 lg:grid-cols-2">
                                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
                                  <div className="flex items-center justify-between gap-2">
                                    <p className="font-semibold text-slate-200">
                                      Installed Packages ({filteredPkgs.length} / {allPkgs.length})
                                    </p>
                                    <input
                                      value={invPkgFilter}
                                      onChange={(e) => setInvPkgFilter(e.target.value)}
                                      placeholder="Filter packages..."
                                      className="w-40 rounded border border-slate-700 bg-slate-900 px-2 py-1 font-mono text-[11px] text-white"
                                    />
                                  </div>
                                  {filteredPkgs.length === 0 ? (
                                    <p className="mt-2 text-slate-500">No matching packages.</p>
                                  ) : (
                                    <div className="mt-2 max-h-48 overflow-auto font-mono text-[11px]">
                                      <ul className="divide-y divide-slate-800/70">
                                        {filteredPkgs.slice(0, 200).map((pkg, idx) => (
                                          <li
                                            key={`${asText(pkg.ecosystem, "pkg")}-${pkg.name}-${pkg.version}-${idx}`}
                                            className="flex items-center justify-between py-1"
                                          >
                                            <span className="text-slate-200">{pkg.name}</span>
                                            <span className="text-slate-400">{pkg.version}</span>
                                          </li>
                                        ))}
                                      </ul>
                                      {filteredPkgs.length > 200 && (
                                        <p className="mt-1 text-slate-500">
                                          Showing first 200 of {filteredPkgs.length} packages; refine filter to narrow.
                                        </p>
                                      )}
                                    </div>
                                  )}
                                </div>

                                <div className="rounded-lg border border-slate-800 bg-slate-950/60 p-3">
                                  <div className="flex items-center justify-between gap-2">
                                    <p className="font-semibold text-slate-200">
                                      PATH Executables ({filteredExes.length} / {allExes.length})
                                    </p>
                                    <input
                                      value={invExeFilter}
                                      onChange={(e) => setInvExeFilter(e.target.value)}
                                      placeholder="Filter binaries..."
                                      className="w-40 rounded border border-slate-700 bg-slate-900 px-2 py-1 font-mono text-[11px] text-white"
                                    />
                                  </div>
                                  {filteredExes.length === 0 ? (
                                    <p className="mt-2 text-slate-500">No matching executables.</p>
                                  ) : (
                                    <div className="mt-2 flex max-h-48 flex-wrap gap-1.5 overflow-auto font-mono text-[11px]">
                                      {filteredExes.slice(0, 200).map((exe, idx) => (
                                        <span
                                          key={`${exe}-${idx}`}
                                          className="rounded border border-slate-800 bg-slate-900 px-1.5 py-0.5 text-slate-300"
                                        >
                                          {exe}
                                        </span>
                                      ))}
                                      {filteredExes.length > 200 && (
                                        <span className="text-slate-500">
                                          +{filteredExes.length - 200} more
                                        </span>
                                      )}
                                    </div>
                                  )}
                                </div>
                              </div>
                            </>
                          );
                        })()
                      )}
                    </div>
                  )}
                </section>
              )}
            </div>
          )}

          {/* TAB 2: Event Timeline & Payloads */}
          {tab === "events" && (
            <div className="space-y-4">
              {(data.code_turns?.length ?? 0) > 0 && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-sm font-semibold text-white">
                      Code Execution Turns ({data.code_turns!.length})
                      <HelpTip
                        title="Code Mode Turns & Linked Broker Calls"
                        body="Each code_executed turn grouped with the host-observed MCP tool_called and RLM model_called events stamped with its code_turn_id. Script and output bodies require evidence.bodies."
                        docPath="provrun.html"
                      />
                    </h2>
                    <span className="text-slate-400">
                      Bodies access: {data.has_bodies_access ? "granted" : "restricted (usage only)"}
                    </span>
                  </div>
                  <div className="mt-3 space-y-2">
                    {data.code_turns!.map((turn, idx) => {
                      const turnKey = `${turn.code_turn_id ?? "turn"}-${turn.seq}-${idx}`;
                      const open = expandedTurnKey === turnKey;
                      const turnPayload = turn.payload ? payloads[turn.payload] : null;
                      const payloadObj =
                        turnPayload && isPlainRecord(turnPayload.content) ? turnPayload.content : null;
                      const isStructuredTurnPayload =
                        payloadObj !== null &&
                        (typeof payloadObj.script === "string" ||
                          (payloadObj.stdout !== undefined &&
                            payloadObj.stdout !== null &&
                            payloadObj.stdout !== "") ||
                          (payloadObj.stderr !== undefined &&
                            payloadObj.stderr !== null &&
                            payloadObj.stderr !== ""));
                      return (
                        <div key={turnKey} className="rounded-lg border border-slate-800 bg-slate-950/70">
                          <button
                            type="button"
                            onClick={() => setExpandedTurnKey(open ? null : turnKey)}
                            className="flex w-full flex-wrap items-center justify-between gap-2 px-3 py-2 text-left font-mono hover:bg-slate-900/70"
                          >
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="text-indigo-300">
                                {turn.code_turn_id || `turn #${turn.turn_index ?? idx + 1}`}
                              </span>
                              {turn.lang && (
                                <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                                  {turn.lang}
                                </span>
                              )}
                              {turn.orphan ? (
                                <span className="rounded bg-amber-950/80 px-1.5 py-0.5 text-[10px] text-amber-300">
                                  incomplete turn
                                </span>
                              ) : turn.timed_out ? (
                                <span className="rounded bg-rose-950/80 px-1.5 py-0.5 text-[10px] text-rose-300">
                                  timed out
                                </span>
                              ) : (
                                <span
                                  className={`rounded px-1.5 py-0.5 text-[10px] ${
                                    turn.exit_code === null
                                      ? "bg-slate-800 text-slate-300"
                                      : turn.exit_code === 0
                                        ? "bg-emerald-950/80 text-emerald-300"
                                        : "bg-rose-950/80 text-rose-300"
                                  }`}
                                >
                                  exit {turn.exit_code ?? "—"}
                                </span>
                              )}
                              {turn.container_recycled && (
                                <span className="rounded bg-amber-950/80 px-1.5 py-0.5 text-[10px] text-amber-300">
                                  container recycled
                                </span>
                              )}
                              <span className="rounded bg-cyan-950/70 px-1.5 py-0.5 text-[10px] text-cyan-300">
                                {turn.linked_calls.length} observed{" "}
                                {turn.linked_calls.length === 1 ? "call" : "calls"}
                              </span>
                            </div>
                            <div className="flex items-center gap-3 text-[11px] text-slate-400">
                              {turn.duration_ms !== null && <span>{turn.duration_ms.toFixed(1)} ms</span>}
                              {turn.stdout_bytes !== null && <span>stdout {turn.stdout_bytes} B</span>}
                              {turn.stderr_bytes !== null && turn.stderr_bytes > 0 && (
                                <span>stderr {turn.stderr_bytes} B</span>
                              )}
                              <span className="text-slate-500">{turn.time}</span>
                            </div>
                          </button>

                          {open && (
                            <div className="space-y-3 border-t border-slate-800 p-3 font-mono text-[11px]">
                              <div className="grid gap-1 text-slate-400 sm:grid-cols-2">
                                {turn.script_sha256 && <span>script_sha256: {turn.script_sha256.slice(0, 16)}</span>}
                                {turn.stdout_sha256 && <span>stdout_sha256: {turn.stdout_sha256.slice(0, 16)}</span>}
                                {turn.stderr_sha256 && <span>stderr_sha256: {turn.stderr_sha256.slice(0, 16)}</span>}
                                {turn.stdout_path && <span>stdout_path: {turn.stdout_path}</span>}
                                {turn.stderr_path && <span>stderr_path: {turn.stderr_path}</span>}
                              </div>

                              {turn.warnings.length > 0 && (
                                <div className="rounded border border-amber-900/70 bg-amber-950/30 p-2 text-amber-200">
                                  {turn.warnings.map((w, wi) => (
                                    <p key={wi}>{w}</p>
                                  ))}
                                </div>
                              )}

                              {turn.payload && (
                                <div className="space-y-2">
                                  <div className="flex flex-wrap items-center justify-between gap-2">
                                    <div className="flex items-center gap-2">
                                      <span className="text-slate-400">Turn payload SHA-256: {turn.payload}</span>
                                      {turnPayload?.truncated && (
                                        <span className="rounded bg-amber-950/80 px-1.5 py-0.5 text-[10px] text-amber-300">
                                          truncated
                                        </span>
                                      )}
                                    </div>
                                    {data.has_bodies_access && !turnPayload && (
                                      <button
                                        type="button"
                                        disabled={loadingPayload === turn.payload}
                                        onClick={() => void handleFetchPayload(turn.payload!)}
                                        className="rounded border border-indigo-700 bg-indigo-950/70 px-2.5 py-1 text-indigo-200 hover:bg-indigo-900"
                                      >
                                        {loadingPayload === turn.payload
                                          ? "Loading..."
                                          : "Inspect Script & Output"}
                                      </button>
                                    )}
                                  </div>
                                  {isStructuredTurnPayload && payloadObj ? (
                                    <div className="space-y-2">
                                      {typeof payloadObj.script === "string" && (
                                        <div>
                                          <p className="mb-1 text-slate-400">Script:</p>
                                          <pre className="max-h-60 overflow-auto rounded border border-indigo-900/60 bg-slate-900 p-2 text-sky-200">
                                            {payloadObj.script}
                                          </pre>
                                        </div>
                                      )}
                                      {payloadObj.stdout !== undefined &&
                                        payloadObj.stdout !== null &&
                                        payloadObj.stdout !== "" && (
                                          <div>
                                            <p className="mb-1 text-slate-400">stdout:</p>
                                            <pre className="max-h-56 overflow-auto rounded border border-emerald-900/60 bg-slate-900 p-2 text-emerald-200">
                                              {typeof payloadObj.stdout === "string"
                                                ? payloadObj.stdout
                                                : JSON.stringify(payloadObj.stdout, null, 2)}
                                            </pre>
                                          </div>
                                        )}
                                      {payloadObj.stderr !== undefined &&
                                        payloadObj.stderr !== null &&
                                        payloadObj.stderr !== "" && (
                                          <div>
                                            <p className="mb-1 text-slate-400">stderr:</p>
                                            <pre className="max-h-56 overflow-auto rounded border border-rose-900/60 bg-slate-900 p-2 text-rose-200">
                                              {typeof payloadObj.stderr === "string"
                                                ? payloadObj.stderr
                                                : JSON.stringify(payloadObj.stderr, null, 2)}
                                            </pre>
                                          </div>
                                        )}
                                    </div>
                                  ) : (
                                    turnPayload && (
                                      <pre className="max-h-64 overflow-auto rounded border border-indigo-900/60 bg-slate-900 p-2 text-emerald-200">
                                        {typeof turnPayload.content === "string"
                                          ? turnPayload.content
                                          : JSON.stringify(turnPayload.content, null, 2)}
                                      </pre>
                                    )
                                  )}
                                </div>
                              )}

                              <div>
                                <p className="mb-1.5 font-sans text-xs font-semibold text-slate-200">
                                  Linked Host-Observed Calls ({turn.linked_calls.length})
                                </p>
                                {turn.linked_calls.length === 0 ? (
                                  <p className="font-sans text-slate-500">
                                    No host-observed MCP or LLM sub-calls recorded during this turn.
                                  </p>
                                ) : (
                                  <div className="space-y-2">
                                    {turn.linked_calls.map((call) => {
                                      const callPayload = call.payload ? payloads[call.payload] : null;
                                      const label =
                                        call.type === "tool_called"
                                          ? String(call.data.tool || call.component || "mcp_tool")
                                          : String(call.data.model || call.data.model_uri || call.component || "llm");
                                      return (
                                        <div
                                          key={call.seq}
                                          className="rounded border border-slate-800 bg-slate-900/80 p-2.5"
                                        >
                                          <div className="flex flex-wrap items-center justify-between gap-2">
                                            <div className="flex items-center gap-2">
                                              <span className="text-slate-500">#{call.seq}</span>
                                              <span
                                                className={`rounded px-1.5 py-0.5 text-[10px] ${
                                                  call.type === "tool_called"
                                                    ? "bg-amber-950/80 text-amber-200"
                                                    : "bg-indigo-950/80 text-indigo-200"
                                                }`}
                                              >
                                                {call.type}
                                              </span>
                                              <span className="text-slate-200">{label}</span>
                                              <span className="rounded bg-emerald-950/70 px-1.5 py-0.5 text-[10px] text-emerald-300">
                                                {call.confidence}
                                              </span>
                                            </div>
                                            <span className="text-slate-500">{call.time}</span>
                                          </div>
                                          <pre className="mt-1.5 max-h-40 overflow-auto rounded bg-slate-950 p-2 text-slate-300">
                                            {JSON.stringify(call.data, null, 2)}
                                          </pre>
                                          {call.payload && data.has_bodies_access && (
                                            <div className="mt-2 space-y-1.5">
                                              {!callPayload ? (
                                                <button
                                                  type="button"
                                                  disabled={loadingPayload === call.payload}
                                                  onClick={() => void handleFetchPayload(call.payload!)}
                                                  className="rounded border border-indigo-700 bg-indigo-950/70 px-2 py-0.5 text-indigo-200 hover:bg-indigo-900"
                                                >
                                                  {loadingPayload === call.payload
                                                    ? "Loading..."
                                                    : "Load Call Payload"}
                                                </button>
                                              ) : (
                                                <pre className="max-h-56 overflow-auto rounded border border-indigo-900/60 bg-slate-950 p-2 text-emerald-200">
                                                  {typeof callPayload.content === "string"
                                                    ? callPayload.content
                                                    : JSON.stringify(callPayload.content, null, 2)}
                                                </pre>
                                              )}
                                            </div>
                                          )}
                                        </div>
                                      );
                                    })}
                                  </div>
                                )}
                              </div>
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </section>
              )}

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
            </div>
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
