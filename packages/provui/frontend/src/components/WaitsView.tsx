import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ApiError,
  fetchExecutionSteer,
  fetchWaitDetail,
  fetchWaits,
  postExecutionSteer,
  resolveWait,
  resumeExecution,
} from "../api";
import type { SteerRecord, WaitConflictDetail, WaitDetailResponse, WaitRecord } from "../types";
import { mergeResolvedWait, parseConflictReceipt, receiptFromWait, waitStatusBadgeClass } from "../uiDocModel";
import { runPath, waitPath, waitsListPath } from "../urlState";
import { waitEventsBus } from "../waitEventsBus";
import { HelpTip } from "./HelpTip";
import { UiDocRenderer } from "./UiDocRenderer";

interface WaitsViewProps {
  waitId: string | null;
  initialStatus: string;
  initialKind: string;
  initialRole: string;
  initialExecutionId: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
  onActiveCountChange?: (count: number) => void;
}

const WAIT_STATUS_OPTIONS = ["active", "all", "approved", "rejected", "answered", "timed_out", "cancelled"] as const;
const WAIT_KIND_OPTIONS = ["", "approval", "clarification", "artifact_review", "form", "timer", "external_event"] as const;

export function WaitsView({
  waitId,
  initialStatus,
  initialKind,
  initialRole,
  initialExecutionId,
  searchQuery,
  onNavigate,
  onAuthExpired,
  onActiveCountChange,
}: WaitsViewProps) {
  const [statusFilter, setStatusFilter] = useState(initialStatus || "active");
  const [kindFilter, setKindFilter] = useState(initialKind || "");
  const [roleFilter, setRoleFilter] = useState(initialRole || "");
  const [execFilter, setExecFilter] = useState(initialExecutionId || "");

  const [waits, setWaits] = useState<WaitRecord[]>([]);
  const [loadingList, setLoadingList] = useState(false);
  const [detail, setDetail] = useState<WaitDetailResponse | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);
  const [submittingWaitId, setSubmittingWaitId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [receipt, setReceipt] = useState<WaitConflictDetail | null>(null);
  const [sseConnected, setSseConnected] = useState(() => waitEventsBus.getConnected());

  // Steering + Resume state for the owning execution
  const [steerList, setSteerList] = useState<SteerRecord[]>([]);
  const [steerDraft, setSteerDraft] = useState("");
  const [steeringWaitId, setSteeringWaitId] = useState<string | null>(null);
  const [resumingWaitId, setResumingWaitId] = useState<string | null>(null);

  const submitting = Boolean(waitId && submittingWaitId === waitId);
  const steering = Boolean(waitId && steeringWaitId === waitId);
  const resuming = Boolean(waitId && resumingWaitId === waitId);

  const selectedWaitIdRef = useRef<string | null>(waitId);
  selectedWaitIdRef.current = waitId;
  const waitSelectionGenRef = useRef<number>(0);
  const listReqSeqRef = useRef<number>(0);
  const detailReqSeqRef = useRef<number>(0);
  const loadListRef = useRef<() => Promise<void>>(async () => {});
  const loadDetailRef = useRef<(targetId: string) => Promise<void>>(async () => {});

  useEffect(() => {
    setStatusFilter(initialStatus || "active");
    setKindFilter(initialKind || "");
    setRoleFilter(initialRole || "");
    setExecFilter(initialExecutionId || "");
  }, [initialStatus, initialKind, initialRole, initialExecutionId]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load waits.");
    },
    [onAuthExpired],
  );

  const loadList = useCallback(async () => {
    const reqSeq = ++listReqSeqRef.current;
    setLoadingList(true);
    setError(null);
    try {
      const res = await fetchWaits({
        status: statusFilter === "all" ? undefined : statusFilter,
        kind: kindFilter || undefined,
        required_role: roleFilter.trim() || undefined,
        execution_id: execFilter.trim() || undefined,
        limit: 100,
      });
      if (listReqSeqRef.current !== reqSeq) return;
      setWaits(res.waits);
      if (statusFilter === "active" && !kindFilter && !roleFilter.trim() && !execFilter.trim()) {
        onActiveCountChange?.(res.waits.length);
      }
    } catch (err) {
      if (listReqSeqRef.current !== reqSeq) return;
      handleApiError(err);
    } finally {
      if (listReqSeqRef.current === reqSeq) setLoadingList(false);
    }
  }, [statusFilter, kindFilter, roleFilter, execFilter, handleApiError, onActiveCountChange]);

  const loadDetail = useCallback(
    async (targetId: string) => {
      const reqSeq = ++detailReqSeqRef.current;
      setLoadingDetail(true);
      setError(null);
      try {
        const res = await fetchWaitDetail(targetId);
        if (selectedWaitIdRef.current !== targetId || detailReqSeqRef.current !== reqSeq) return;
        setDetail(res);
        setReceipt(receiptFromWait(res.wait));
        if (res.wait.execution_id) {
          fetchExecutionSteer(res.wait.execution_id)
            .then((st) => {
              if (selectedWaitIdRef.current === targetId && detailReqSeqRef.current === reqSeq) {
                setSteerList(st.messages);
              }
            })
            .catch(() => {
              if (selectedWaitIdRef.current === targetId && detailReqSeqRef.current === reqSeq) {
                setSteerList([]);
              }
            });
        }
      } catch (err) {
        if (selectedWaitIdRef.current !== targetId || detailReqSeqRef.current !== reqSeq) return;
        setDetail(null);
        handleApiError(err);
      } finally {
        if (selectedWaitIdRef.current === targetId && detailReqSeqRef.current === reqSeq) {
          setLoadingDetail(false);
        }
      }
    },
    [handleApiError],
  );

  loadListRef.current = loadList;
  loadDetailRef.current = loadDetail;

  useEffect(() => {
    void loadList();
  }, [loadList]);

  useEffect(() => {
    waitSelectionGenRef.current += 1;
    detailReqSeqRef.current += 1;
    setDetail(null);
    setReceipt(null);
    setSteerList([]);
    setSteerDraft("");
    setNotice(null);
    setError(null);
    if (!waitId) {
      return;
    }
    void loadDetail(waitId);
  }, [waitId, loadDetail]);

  // Subscribe to the single per-tab wait SSE bus hosted by AppShell (coalesced to prevent replay storms).
  useEffect(() => {
    let active = true;
    let listDebounceTimer: number | null = null;
    let detailDebounceTimer: number | null = null;
    let pendingDetailId: string | null = null;

    const scheduleListRefresh = () => {
      if (!active) return;
      if (listDebounceTimer !== null) window.clearTimeout(listDebounceTimer);
      listDebounceTimer = window.setTimeout(() => {
        listDebounceTimer = null;
        if (active) void loadListRef.current();
      }, 150);
    };

    const scheduleDetailRefresh = (targetId: string) => {
      if (!active) return;
      pendingDetailId = targetId;
      if (detailDebounceTimer !== null) window.clearTimeout(detailDebounceTimer);
      detailDebounceTimer = window.setTimeout(() => {
        detailDebounceTimer = null;
        const id = pendingDetailId;
        pendingDetailId = null;
        if (active && id && selectedWaitIdRef.current === id) {
          void loadDetailRef.current(id);
        }
      }, 150);
    };

    const unsubStatus = waitEventsBus.subscribeStatus((connected) => {
      if (active) setSseConnected(connected);
    });

    const unsubEvents = waitEventsBus.subscribe((ev) => {
      if (!active) return;
      if (ev.event_type === "resync" || ev.event_type === "wait_opened") {
        scheduleListRefresh();
        return;
      }
      if (ev.event_type === "wait_resolved" || ev.event_type === "wait_expired") {
        scheduleListRefresh();
        const curId = selectedWaitIdRef.current;
        if (curId && ev.wait_id === curId) {
          detailReqSeqRef.current += 1;
          const status =
            typeof ev.payload.status === "string"
              ? ev.payload.status
              : ev.event_type === "wait_expired"
                ? "timed_out"
                : "settled";
          const decision = typeof ev.payload.decision === "string" ? ev.payload.decision : null;
          setReceipt({
            wait_id: curId,
            status,
            decision,
            resolved_at: typeof ev.payload.resolved_at === "string" ? ev.payload.resolved_at : ev.created_at ?? null,
            message: `Updated live: wait ${curId} is now ${status}${decision ? ` (${decision})` : ""}.`,
          });
          scheduleDetailRefresh(curId);
        }
      }
    });

    return () => {
      active = false;
      unsubStatus();
      unsubEvents();
      if (listDebounceTimer !== null) window.clearTimeout(listDebounceTimer);
      if (detailDebounceTimer !== null) window.clearTimeout(detailDebounceTimer);
    };
  }, []);

  const visibleWaits = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) return waits;
    return waits.filter((w) => {
      const hay = [
        w.wait_id,
        w.execution_id,
        w.kind,
        w.status,
        w.run_id ?? "",
        w.app_uri ?? "",
        ...(w.required_roles ?? []),
        w.bodies_redacted ? "" : (w.prompt_text ?? ""),
      ]
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
  }, [waits, searchQuery]);

  async function handleResolve(payload: Record<string, unknown>, decision?: "approved" | "rejected" | "answered") {
    if (!detail) return;
    const wid = detail.wait.wait_id;
    const selGen = waitSelectionGenRef.current;
    setSubmittingWaitId(wid);
    setError(null);
    setNotice(null);
    try {
      const res = await resolveWait(wid, { decision, response: payload, resume: true });
      if (selectedWaitIdRef.current !== wid || waitSelectionGenRef.current !== selGen) return;
      detailReqSeqRef.current += 1;
      setDetail((prev) =>
        prev && prev.wait.wait_id === wid
          ? { ...prev, wait: mergeResolvedWait(prev.wait, res.wait), execution: res.execution ?? prev.execution }
          : prev,
      );
      setReceipt(receiptFromWait(res.wait));
      setNotice(
        `Resolved ${wid} (${res.wait.status})${res.resumed ? " — execution queued to resume." : res.resume_error ? ` — resume note: ${res.resume_error}` : "."}`,
      );
      void loadList();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (selectedWaitIdRef.current !== wid || waitSelectionGenRef.current !== selGen) return;
      if (err instanceof ApiError && err.status === 409) {
        detailReqSeqRef.current += 1;
        // Keep user draft alive and display structured conflict receipt banner (`keepDraft`).
        setReceipt(parseConflictReceipt(err.detail, err.message));
        void loadList();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to resolve wait.");
    } finally {
      setSubmittingWaitId((cur) => (cur === wid ? null : cur));
    }
  }

  async function handleCancelWait() {
    if (!detail) return;
    const wid = detail.wait.wait_id;
    const selGen = waitSelectionGenRef.current;
    setSubmittingWaitId(wid);
    setError(null);
    setNotice(null);
    try {
      const res = await resolveWait(wid, { decision: "cancelled", resume: false });
      if (selectedWaitIdRef.current !== wid || waitSelectionGenRef.current !== selGen) return;
      detailReqSeqRef.current += 1;
      setDetail((prev) =>
        prev && prev.wait.wait_id === wid
          ? { ...prev, wait: mergeResolvedWait(prev.wait, res.wait), execution: res.execution ?? prev.execution }
          : prev,
      );
      setReceipt(receiptFromWait(res.wait));
      setNotice(`Cancelled wait ${wid}.`);
      void loadList();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      if (selectedWaitIdRef.current !== wid || waitSelectionGenRef.current !== selGen) return;
      if (err instanceof ApiError && err.status === 409) {
        detailReqSeqRef.current += 1;
        setReceipt(parseConflictReceipt(err.detail, err.message));
        void loadList();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to cancel wait.");
    } finally {
      setSubmittingWaitId((cur) => (cur === wid ? null : cur));
    }
  }

  async function handleSendSteer() {
    if (!detail || !steerDraft.trim()) return;
    const reqWaitId = detail.wait.wait_id;
    const selGen = waitSelectionGenRef.current;
    const eid = detail.wait.execution_id;
    const text = steerDraft.trim();
    setSteeringWaitId(reqWaitId);
    setError(null);
    try {
      const res = await postExecutionSteer(eid, text);
      if (selectedWaitIdRef.current !== reqWaitId || waitSelectionGenRef.current !== selGen) return;
      detailReqSeqRef.current += 1;
      setSteerDraft("");
      setSteerList((prev) => [...prev, res.steer]);
      setNotice(`Queued steering message #${res.steer.seq} for ${eid}.`);
    } catch (err) {
      if (selectedWaitIdRef.current !== reqWaitId || waitSelectionGenRef.current !== selGen) return;
      handleApiError(err);
    } finally {
      setSteeringWaitId((cur) => (cur === reqWaitId ? null : cur));
    }
  }

  async function handleResumeExecution() {
    if (!detail) return;
    const reqWaitId = detail.wait.wait_id;
    const selGen = waitSelectionGenRef.current;
    const eid = detail.wait.execution_id;
    setResumingWaitId(reqWaitId);
    setError(null);
    try {
      const res = await resumeExecution(eid);
      if (selectedWaitIdRef.current !== reqWaitId || waitSelectionGenRef.current !== selGen) return;
      detailReqSeqRef.current += 1;
      if (res.execution) {
        setDetail((prev) =>
          prev && prev.wait.wait_id === reqWaitId ? { ...prev, execution: res.execution ?? prev.execution } : prev,
        );
      }
      setNotice(`Resumed execution ${eid}.`);
      void loadList();
    } catch (err) {
      if (selectedWaitIdRef.current !== reqWaitId || waitSelectionGenRef.current !== selGen) return;
      handleApiError(err);
    } finally {
      setResumingWaitId((cur) => (cur === reqWaitId ? null : cur));
    }
  }

  const activeWait = detail?.wait;
  const activeExec = detail?.execution;

  return (
    <section className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-amber-400">Human-in-the-Loop</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Approvals &amp; Forms
            <HelpTip
              title="HITL Approvals & Forms"
              body="Durable waits opened by policy approval gates, deferred tools, or human.ask() forms. Resolving a wait records an audited provevi event, dismisses cards live across tabs, and resumes the parked execution."
              docPath="provui.html"
            />
          </h1>
        </div>
        <div className="flex items-center gap-2 text-xs">
          <span
            className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 font-medium ${
              sseConnected ? "bg-emerald-950/70 text-emerald-300" : "bg-slate-800 text-slate-400"
            }`}
          >
            <span className={`h-1.5 w-1.5 rounded-full ${sseConnected ? "bg-emerald-400" : "bg-slate-500"}`} />
            {sseConnected ? "Live updates" : "Reconnecting"}
          </span>
          <button
            type="button"
            onClick={() => {
              void loadList();
              if (waitId) void loadDetail(waitId);
            }}
            className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200 hover:border-slate-500"
          >
            Refresh
          </button>
        </div>
      </div>

      {/* Filters */}
      <div className="flex flex-wrap items-end gap-3 rounded-xl border border-slate-800 bg-slate-900 p-4 text-xs">
        <label className="space-y-1">
          <span className="block text-[11px] text-slate-400">Status</span>
          <select
            aria-label="Wait status filter"
            value={statusFilter}
            onChange={(e) => {
              const next = e.target.value;
              setStatusFilter(next);
              if (!waitId) {
                onNavigate(waitsListPath({ status: next, kind: kindFilter, requiredRole: roleFilter, executionId: execFilter }), {
                  replace: true,
                });
              }
            }}
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white"
          >
            {WAIT_STATUS_OPTIONS.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </label>

        <label className="space-y-1">
          <span className="block text-[11px] text-slate-400">Kind</span>
          <select
            aria-label="Wait kind filter"
            value={kindFilter}
            onChange={(e) => {
              const next = e.target.value;
              setKindFilter(next);
              if (!waitId) {
                onNavigate(waitsListPath({ status: statusFilter, kind: next, requiredRole: roleFilter, executionId: execFilter }), {
                  replace: true,
                });
              }
            }}
            className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white"
          >
            {WAIT_KIND_OPTIONS.map((k) => (
              <option key={k || "all"} value={k}>
                {k || "all kinds"}
              </option>
            ))}
          </select>
        </label>

        <label className="space-y-1">
          <span className="block text-[11px] text-slate-400">Required role</span>
          <input
            type="text"
            value={roleFilter}
            onChange={(e) => setRoleFilter(e.target.value)}
            placeholder="e.g. compliance"
            className="w-36 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white placeholder-slate-500"
          />
        </label>

        <label className="space-y-1">
          <span className="block text-[11px] text-slate-400">Execution ID</span>
          <input
            type="text"
            value={execFilter}
            onChange={(e) => setExecFilter(e.target.value)}
            placeholder="exec-..."
            className="w-44 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white placeholder-slate-500"
          />
        </label>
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

      <div className="grid gap-6 lg:grid-cols-12">
        {/* Left pane: Inbox list (bookmarkable wait_id links + RBAC-safe redacted rows) */}
        <div className="space-y-2 lg:col-span-5">
          {loadingList && waits.length === 0 ? (
            <p className="text-xs text-slate-400">Loading waits...</p>
          ) : visibleWaits.length === 0 ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-center text-xs text-slate-400">
              No waits match the current filters.
            </div>
          ) : (
            visibleWaits.map((w) => {
              const selected = w.wait_id === waitId;
              const href = waitPath(w.wait_id);
              return (
                <a
                  key={w.wait_id}
                  href={href}
                  onClick={(e) => {
                    if (!e.metaKey && !e.ctrlKey && !e.shiftKey && e.button === 0) {
                      e.preventDefault();
                      onNavigate(href);
                    }
                  }}
                  className={`block rounded-xl border p-4 text-xs transition ${
                    selected
                      ? "border-indigo-500 bg-indigo-950/30 ring-1 ring-indigo-500/40"
                      : "border-slate-800 bg-slate-900 hover:border-slate-600"
                  }`}
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="font-mono font-semibold text-white">{w.wait_id}</span>
                    <div className="flex items-center gap-1.5">
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300">
                        {w.kind}
                      </span>
                      <span className={`rounded px-1.5 py-0.5 text-[10px] font-medium ${waitStatusBadgeClass(w.status)}`}>
                        {w.status}
                      </span>
                    </div>
                  </div>

                  {w.bodies_redacted ? (
                    <p className="mt-1.5 text-[11px] italic text-purple-300/90">
                      Body redacted (evidence.bodies required)
                    </p>
                  ) : w.prompt_text ? (
                    <p className="mt-1.5 line-clamp-2 text-slate-300">{w.prompt_text}</p>
                  ) : null}

                  <div className="mt-2 flex flex-wrap items-center gap-2 font-mono text-[10px] text-slate-400">
                    <span>{w.execution_id}</span>
                    {w.required_roles.length > 0 && (
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-amber-300">
                        roles: {w.required_roles.join(", ")}
                      </span>
                    )}
                    {w.deadline_at && <span>due: {w.deadline_at}</span>}
                  </div>
                </a>
              );
            })
          )}
        </div>

        {/* Right pane: Wait detail + UiDocRenderer */}
        <div className="lg:col-span-7">
          {!waitId ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-8 text-center text-xs text-slate-400">
              Select a wait from the inbox to inspect its context and respond.
            </div>
          ) : loadingDetail && !activeWait ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-8 text-center text-xs text-slate-400">
              Loading wait {waitId}...
            </div>
          ) : !activeWait ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-8 text-center text-xs text-slate-400">
              Wait <span className="font-mono">{waitId}</span> could not be loaded.
            </div>
          ) : (
            <div className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <div className="flex flex-wrap items-start justify-between gap-3 border-b border-slate-800 pb-4">
                <div className="space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <h2 className="font-mono text-base font-semibold text-white">{activeWait.wait_id}</h2>
                    <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-indigo-300">
                      {activeWait.kind}
                    </span>
                    <span className={`rounded px-2 py-0.5 text-[11px] font-medium ${waitStatusBadgeClass(activeWait.status)}`}>
                      {activeWait.status}
                    </span>
                  </div>
                  <div className="flex flex-wrap items-center gap-3 font-mono text-[11px] text-slate-400">
                    <span>exec: {activeWait.execution_id}</span>
                    {activeWait.run_id && (
                      <a
                        href={runPath(activeWait.run_id)}
                        onClick={(e) => {
                          if (!e.metaKey && !e.ctrlKey && !e.shiftKey && e.button === 0) {
                            e.preventDefault();
                            onNavigate(runPath(activeWait.run_id!));
                          }
                        }}
                        className="text-indigo-300 hover:underline"
                      >
                        run: {activeWait.run_id}
                      </a>
                    )}
                    {activeWait.required_roles.length > 0 && (
                      <span className="text-amber-300">roles: {activeWait.required_roles.join(", ")}</span>
                    )}
                    {activeWait.forbid_self_approval && (
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-300">
                        no self-approval
                      </span>
                    )}
                  </div>
                </div>
                {activeExec && (activeExec.status === "paused" || activeExec.status === "waiting_human") && activeWait.status !== "active" && (
                  <button
                    type="button"
                    disabled={resuming}
                    onClick={() => void handleResumeExecution()}
                    className="rounded-lg border border-indigo-600 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-950 disabled:opacity-50"
                  >
                    {resuming ? "Resuming..." : "Resume Execution"}
                  </button>
                )}
              </div>

              <UiDocRenderer
                draftKey={activeWait.wait_id}
                surface="full"
                ast={activeWait.ui_doc_ast}
                uiDocText={activeWait.ui_doc}
                schema={activeWait.response_schema}
                context={activeWait.context}
                runId={activeWait.run_id}
                promptText={activeWait.prompt_text}
                waitKind={activeWait.kind}
                bodiesRedacted={activeWait.bodies_redacted}
                submitting={submitting}
                settledReceipt={receipt}
                onSubmit={handleResolve}
                onCancelWait={activeWait.status === "active" ? handleCancelWait : undefined}
                onAuthExpired={onAuthExpired}
              />

              {/* Durable steering inbox for the owning execution */}
              {activeExec && !["completed", "failed", "cancelled"].includes(activeExec.status) && (
                <div className="space-y-2 border-t border-slate-800 pt-4">
                  <p className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
                    Execution Steering ({steerList.length} queued)
                  </p>
                  {steerList.length > 0 && (
                    <ul className="space-y-1 rounded-lg border border-slate-800 bg-slate-950/70 p-2.5">
                      {steerList.map((st) => (
                        <li key={st.steer_id} className="flex items-start justify-between gap-2 text-[11px]">
                          <span className="font-mono text-indigo-300">#{st.seq}</span>
                          <span className="flex-1 text-slate-200">
                            {st.bodies_redacted ? "<redacted>" : st.body_text}
                          </span>
                          <span className="text-slate-500">
                            {st.bodies_redacted ? "<redacted>" : st.author_actor ?? ""}
                          </span>
                        </li>
                      ))}
                    </ul>
                  )}
                  <div className="flex gap-2">
                    <input
                      type="text"
                      value={steerDraft}
                      onChange={(e) => setSteerDraft(e.target.value)}
                      placeholder="Queue guidance for the next agent turn..."
                      className="flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none"
                    />
                    <button
                      type="button"
                      disabled={steering || !steerDraft.trim()}
                      onClick={() => void handleSendSteer()}
                      className="rounded-lg border border-indigo-600 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900 disabled:opacity-50"
                    >
                      {steering ? "Sending..." : "Steer"}
                    </button>
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </section>
  );
}
