import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ApiError,
  createEvalAssessment,
  createEvalPairwise,
  fetchEvalRunJudgeTrace,
  fetchEvalRunTrace,
  saveAnswerFromRun,
  verifyRunEvidence,
} from "../api";
import type {
  EvalAssessment,
  EvalJudgeTraceResponse,
  EvalRunItem,
  EvalRunTraceResponse,
  EvalTraceSpan,
  EvidenceVerifyResponse,
} from "../types";
import { runPath } from "../urlState";

interface RunDetailStepperProps {
  runs: EvalRunItem[];
  currentRunId: string;
  experimentUri: string;
  onSelectRun: (runId: string) => void;
  onBackToList: () => void;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onRefresh: () => void;
  onAuthExpired: () => void;
}

function isEditableTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName.toLowerCase();
  return tag === "input" || tag === "textarea" || tag === "select" || target.isContentEditable;
}

function formatUsd(val: number): string {
  if (val === 0) return "$0.00";
  if (val < 0.01) return `$${val.toFixed(6)}`;
  return `$${val.toFixed(4)}`;
}

function formatMs(val: number | null): string {
  if (val === null) return "—";
  if (val >= 1000) return `${(val / 1000).toFixed(2)}s`;
  return `${Math.round(val)}ms`;
}

function SafeMarkdown({ text }: { text: string }) {
  const blocks = useMemo(() => text.split(/\n{2,}/), [text]);
  return (
    <div className="space-y-3 text-sm leading-relaxed text-slate-200">
      {blocks.map((block, idx) => {
        const trimmed = block.trim();
        if (!trimmed) return null;
        if (trimmed.startsWith("```")) {
          const code = trimmed.replace(/^```[^\n]*\n?/, "").replace(/```$/, "");
          return (
            <pre key={idx} className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-xs text-emerald-200">
              {code}
            </pre>
          );
        }
        if (trimmed.startsWith("### ")) {
          return (
            <h4 key={idx} className="text-sm font-semibold text-white">
              {trimmed.slice(4)}
            </h4>
          );
        }
        if (trimmed.startsWith("## ")) {
          return (
            <h3 key={idx} className="text-base font-semibold text-white">
              {trimmed.slice(3)}
            </h3>
          );
        }
        if (trimmed.startsWith("# ")) {
          return (
            <h2 key={idx} className="text-lg font-semibold text-white">
              {trimmed.slice(2)}
            </h2>
          );
        }
        const lines = trimmed.split("\n");
        if (lines.every((l) => /^[-*]\s+/.test(l.trim()))) {
          return (
            <ul key={idx} className="list-disc space-y-1 pl-5 text-slate-200">
              {lines.map((l, li) => (
                <li key={li}>{l.trim().replace(/^[-*]\s+/, "")}</li>
              ))}
            </ul>
          );
        }
        return (
          <p key={idx} className="whitespace-pre-wrap">
            {trimmed}
          </p>
        );
      })}
    </div>
  );
}

function SpanList({
  spans,
  showMessages,
  messagesRedacted,
}: {
  spans: EvalTraceSpan[];
  showMessages: boolean;
  messagesRedacted: boolean;
}) {
  const maxDur = useMemo(() => Math.max(1, ...spans.map((s) => Number(s.duration_ms ?? 0))), [spans]);
  return (
    <div className="space-y-2">
      {messagesRedacted && showMessages && (
        <div className="rounded-lg border border-amber-700/60 bg-amber-950/40 px-3 py-2 text-xs text-amber-200">
          Message bodies redacted (requires <code className="font-mono">evidence.bodies</code> permission).
        </div>
      )}
      {spans.length === 0 ? (
        <p className="text-xs text-slate-500">No spans recorded for this run.</p>
      ) : (
        spans.map((sp, i) => {
          const pct = sp.duration_ms ? Math.min(100, Math.max(4, Math.round((sp.duration_ms / maxDur) * 100))) : 4;
          return (
            <div key={`${sp.seq ?? i}-${sp.span_id ?? i}`} className="rounded-lg border border-slate-800 bg-slate-950/70 p-2.5 text-xs">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <span className="rounded bg-indigo-950 px-1.5 py-0.5 font-mono text-[11px] text-indigo-300">
                    {sp.type}
                  </span>
                  <span className="font-medium text-slate-200">{sp.tool ?? sp.model ?? sp.component ?? "step"}</span>
                  {sp.finish_reason && <span className="text-slate-500">({sp.finish_reason})</span>}
                </div>
                <div className="flex items-center gap-3 font-mono text-[11px] text-slate-400">
                  {sp.input_tokens !== undefined && (
                    <span>
                      {sp.input_tokens} in / {sp.output_tokens ?? 0} out
                      {sp.cached_tokens ? ` (${sp.cached_tokens} cached)` : ""}
                    </span>
                  )}
                  {sp.cost_usd !== undefined && <span className="text-emerald-300">{formatUsd(sp.cost_usd)}</span>}
                  <span>+{formatMs(sp.offset_ms)}</span>
                </div>
              </div>
              {sp.duration_ms !== null && sp.duration_ms !== undefined && (
                <div className="mt-1.5 h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
                  <div className="h-full rounded-full bg-indigo-500" style={{ width: `${pct}%` }} />
                </div>
              )}
              {showMessages && sp.messages !== undefined && (
                <pre className="mt-2 max-h-60 overflow-auto rounded border border-slate-800 bg-slate-900 p-2 font-mono text-[11px] text-slate-300">
                  {typeof sp.messages === "string" ? sp.messages : JSON.stringify(sp.messages, null, 2)}
                </pre>
              )}
            </div>
          );
        })
      )}
    </div>
  );
}

export function RunDetailStepper({
  runs,
  currentRunId,
  experimentUri,
  onSelectRun,
  onBackToList,
  onNavigate,
  onRefresh,
  onAuthExpired,
}: RunDetailStepperProps) {
  const idx = runs.findIndex((r) => r.run_id === currentRunId);
  const run = idx >= 0 ? runs[idx] : null;
  const activeRunIdRef = useRef<string | null>(null);
  activeRunIdRef.current = run?.run_id ?? null;

  const [renderMode, setRenderMode] = useState<"rendered" | "raw">("rendered");
  const [showSystemPrompt, setShowSystemPrompt] = useState(false);
  const [copiedLink, setCopiedLink] = useState(false);

  const [traceTab, setTraceTab] = useState<"llm" | "judge" | "mlflow">("llm");
  const [showMessages, setShowMessages] = useState(false);
  const [traceData, setTraceData] = useState<EvalRunTraceResponse | null>(null);
  const [judgeTraceData, setJudgeTraceData] = useState<EvalJudgeTraceResponse | null>(null);
  const [traceError, setTraceError] = useState<string | null>(null);

  const [verifyResult, setVerifyResult] = useState<EvidenceVerifyResponse | null>(null);
  const [verifying, setVerifying] = useState(false);

  const [gradeMetric, setGradeMetric] = useState("accuracy");
  const [gradeValue, setGradeValue] = useState("1");
  const [gradeRationale, setGradeRationale] = useState("");
  const [savingGrade, setSavingGrade] = useState(false);
  const [gradeNotice, setGradeNotice] = useState<string | null>(null);

  const [altIdx, setAltIdx] = useState(0);
  const [pairNotice, setPairNotice] = useState<string | null>(null);
  const [votingPair, setVotingPair] = useState(false);

  const [showRefForm, setShowRefForm] = useState(false);
  const [refUri, setRefUri] = useState("");
  const [refMessage, setRefMessage] = useState("");
  const [savingRef, setSavingRef] = useState(false);
  const [refNotice, setRefNotice] = useState<string | null>(null);

  const alternatives = useMemo(() => {
    if (!run) return [];
    return runs.filter((r) => r.run_id !== run.run_id && r.question_key === run.question_key);
  }, [runs, run]);

  const currentAlt = alternatives.length > 0 ? alternatives[altIdx % alternatives.length] : null;

  useEffect(() => {
    setVerifyResult(null);
    setVerifying(false);
    setTraceData(null);
    setJudgeTraceData(null);
    setTraceError(null);
    setGradeNotice(null);
    setPairNotice(null);
    setShowRefForm(false);
    setRefNotice(null);
    setAltIdx(0);
  }, [run?.run_id]);

  useEffect(() => {
    if (!run) return;
    let active = true;
    setTraceError(null);
    setTraceData(null);
    setJudgeTraceData(null);
    Promise.all([fetchEvalRunTrace(run.run_id, showMessages), fetchEvalRunJudgeTrace(run.run_id, showMessages)])
      .then(([tr, jt]) => {
        if (!active) return;
        setTraceData(tr);
        setJudgeTraceData(jt);
      })
      .catch((err: unknown) => {
        if (!active) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setTraceData(null);
        setJudgeTraceData(null);
        setTraceError(err instanceof Error ? err.message : "Failed to load trace.");
      });
    return () => {
      active = false;
    };
  }, [run?.run_id, showMessages, onAuthExpired]);

  const goPrev = useCallback(() => {
    if (idx > 0) onSelectRun(runs[idx - 1].run_id);
  }, [idx, runs, onSelectRun]);

  const goNext = useCallback(() => {
    if (idx >= 0 && idx < runs.length - 1) onSelectRun(runs[idx + 1].run_id);
  }, [idx, runs, onSelectRun]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (isEditableTarget(e.target) || e.metaKey || e.ctrlKey || e.altKey) return;
      if (e.key === "ArrowLeft") {
        e.preventDefault();
        goPrev();
      } else if (e.key === "ArrowRight") {
        e.preventDefault();
        goNext();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        onBackToList();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [goPrev, goNext, onBackToList]);

  if (!run) {
    return (
      <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
        No matching run in the current filter slice.{" "}
        <button type="button" onClick={onBackToList} className="text-indigo-400 underline">
          Return to Runs
        </button>
      </div>
    );
  }

  const handleCopyShareLink = async () => {
    try {
      await navigator.clipboard.writeText(window.location.href);
      setCopiedLink(true);
      setTimeout(() => setCopiedLink(false), 1800);
    } catch {
      setCopiedLink(false);
    }
  };

  const handleVerify = async () => {
    const targetRunId = run.run_id;
    setVerifying(true);
    try {
      const res = await verifyRunEvidence(targetRunId, { require_bundle: Boolean(run.pinned_bundle) });
      if (activeRunIdRef.current !== targetRunId) return;
      setVerifyResult(res);
    } catch (err) {
      if (activeRunIdRef.current !== targetRunId) return;
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setVerifyResult({
        run_id: targetRunId,
        ok: false,
        problems: [err instanceof Error ? err.message : "Verification request failed."],
        pinned: null,
        experiment: null,
        bundle: null,
        require_bundle: false,
        grant_id: "",
      });
    } finally {
      if (activeRunIdRef.current === targetRunId) {
        setVerifying(false);
      }
    }
  };

  const handleSaveGrade = async (metric: string, value: unknown, rationale: string) => {
    setSavingGrade(true);
    setGradeNotice(null);
    try {
      await createEvalAssessment({
        target_kind: "run",
        target_id: run.run_id,
        name: metric,
        value,
        rationale,
        source: "human",
      });
      setGradeNotice(`Saved human grade ${metric}=${String(value)}.`);
      setGradeRationale("");
      onRefresh();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setGradeNotice(err instanceof Error ? err.message : "Failed to save grade.");
    } finally {
      setSavingGrade(false);
    }
  };

  const handlePairwiseVote = async (winner: "a" | "b" | "tie" | "both_bad") => {
    if (!currentAlt) return;
    setVotingPair(true);
    setPairNotice(null);
    try {
      await createEvalPairwise({
        run_a: run.run_id,
        run_b: currentAlt.run_id,
        winner,
        experiment: experimentUri || (run.experiment_id ? `experiment://${run.experiment_id}` : null),
        question_key: run.question_key,
      });
      setPairNotice(`Recorded pairwise vote (${winner}) vs ${currentAlt.setup}.`);
      setAltIdx((prev) => prev + 1);
      onRefresh();
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setPairNotice(err instanceof Error ? err.message : "Failed to record vote.");
    } finally {
      setVotingPair(false);
    }
  };

  const handleOpenSaveRef = () => {
    const expCore = (experimentUri || (run.experiment_id ? `experiment://${run.experiment_id}` : ""))
      .split("?", 1)[0]
      .replace(/^experiment:\/\//, "")
      .replace(/^\/+|\/+$/g, "");
    const qSlug = (run.question_key || "answer").toLowerCase().replace(/[^a-z0-9._-]+/g, "-").slice(0, 48) || "answer";
    const defaultPrefix = expCore ? `answer://${expCore}` : `answer://default/eval/dev/default/default`;
    setRefUri(`${defaultPrefix}/${qSlug}/reference.txt`);
    setRefMessage(`save reference answer from ${run.run_id}`);
    setRefNotice(null);
    setShowRefForm((v) => !v);
  };

  const handleSaveReference = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!refUri.trim()) return;
    setSavingRef(true);
    setRefNotice(null);
    try {
      const res = await saveAnswerFromRun({
        run_id: run.run_id,
        uri: refUri.trim(),
        message: refMessage.trim() || `save reference answer from ${run.run_id}`,
      });
      setRefNotice(`Saved reference answer -> ${res.pinned} (${res.size} bytes).`);
      setShowRefForm(false);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setRefNotice(err instanceof Error ? err.message : "Failed to save reference answer.");
    } finally {
      setSavingRef(false);
    }
  };

  const judgeAssessments: EvalAssessment[] = run.assessments.filter((a) => a.source === "judge");

  return (
    <div className="space-y-4">
      {/* Top Stepper Navigation Bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-900 px-4 py-3">
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={onBackToList}
            className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-indigo-500"
            title="ArrowUp"
          >
            &uarr; Up
          </button>
          <button
            type="button"
            disabled={idx <= 0}
            onClick={goPrev}
            className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-indigo-500 disabled:opacity-40"
            title="ArrowLeft"
          >
            &larr; Prev
          </button>
          <button
            type="button"
            disabled={idx < 0 || idx >= runs.length - 1}
            onClick={goNext}
            className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-indigo-500 disabled:opacity-40"
            title="ArrowRight"
          >
            Next &rarr;
          </button>
          <span className="ml-2 font-mono text-xs text-slate-400">
            {idx >= 0 ? idx + 1 : 1} / {runs.length}
          </span>
          <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-xs text-indigo-300">{run.run_id}</span>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={() => void handleVerify()}
            disabled={verifying}
            className="rounded-lg border border-emerald-700/70 bg-emerald-950/50 px-2.5 py-1 text-xs font-medium text-emerald-200 hover:bg-emerald-900/50"
          >
            {verifying ? "Verifying..." : verifyResult ? (verifyResult.ok ? "Verified OK" : "Verify Failed") : "Verify Run"}
          </button>
          <button
            type="button"
            onClick={handleOpenSaveRef}
            className="rounded-lg border border-amber-700/70 bg-amber-950/40 px-2.5 py-1 text-xs font-medium text-amber-200 hover:bg-amber-900/50"
          >
            {showRefForm ? "Cancel Ref" : "Save Reference"}
          </button>
          <button
            type="button"
            onClick={() => void handleCopyShareLink()}
            className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs font-medium text-slate-200 hover:border-indigo-500"
          >
            {copiedLink ? "Copied Share Link" : "Copy Share Link"}
          </button>
          <button
            type="button"
            onClick={() => onNavigate(runPath(run.run_id))}
            className="rounded-lg border border-indigo-700/70 bg-indigo-950/60 px-2.5 py-1 text-xs font-medium text-indigo-200 hover:bg-indigo-900/60"
          >
            Full Evidence &rarr;
          </button>
        </div>
      </div>

      {verifyResult && (
        <div
          className={`rounded-lg border px-3 py-2 text-xs ${
            verifyResult.ok
              ? "border-emerald-800 bg-emerald-950/50 text-emerald-200"
              : "border-rose-800 bg-rose-950/50 text-rose-200"
          }`}
        >
          {verifyResult.ok
            ? `Hash chain, outputs and bundle verified cleanly (${verifyResult.pinned ?? "local"}).`
            : `Verification failed: ${verifyResult.problems.join("; ")}`}
        </div>
      )}

      {refNotice && (
        <div className="rounded-lg border border-emerald-800 bg-emerald-950/50 px-3 py-2 text-xs text-emerald-200">
          {refNotice}
        </div>
      )}

      {showRefForm && (
        <form
          onSubmit={(e) => void handleSaveReference(e)}
          className="flex flex-wrap items-center gap-2 rounded-xl border border-amber-800/70 bg-slate-900 p-3 text-xs"
        >
          <span className="font-semibold text-amber-200">Save run output as answer://</span>
          <input
            required
            value={refUri}
            onChange={(e) => setRefUri(e.target.value)}
            placeholder="answer://org/domain/env/.../q1.txt"
            className="min-w-64 flex-1 rounded border border-slate-700 bg-slate-950 px-2.5 py-1 font-mono text-white"
          />
          <input
            value={refMessage}
            onChange={(e) => setRefMessage(e.target.value)}
            placeholder="Commit message"
            className="w-48 rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-white"
          />
          <button
            type="submit"
            disabled={savingRef}
            className="rounded-lg bg-amber-600 px-3 py-1 font-medium text-white hover:bg-amber-500 disabled:opacity-50"
          >
            {savingRef ? "Saving..." : "Commit Reference"}
          </button>
        </form>
      )}

      {/* Main 2-column Stepper Body */}
      <div className="grid gap-4 lg:grid-cols-12">
        {/* Left: Content, Provenance & Traces */}
        <div className="space-y-4 lg:col-span-7">
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <p className="text-xs font-semibold uppercase tracking-wider text-indigo-400">
                  {run.setup} &middot; {run.model}
                </p>
                <h2 className="mt-0.5 text-sm font-semibold text-white">{run.question_key}</h2>
              </div>
              <div className="flex items-center gap-2 font-mono text-xs text-slate-400">
                <span>{run.tokens.input_tokens} in / {run.tokens.output_tokens} out</span>
                {run.tokens.cached_tokens > 0 && <span className="text-cyan-300">{run.tokens.cached_tokens} cached</span>}
                <span className="text-emerald-300">{formatUsd(run.cost_usd)}</span>
                <span>{formatMs(run.latency_ms)}</span>
              </div>
            </div>

            {/* Pinned provenance pills */}
            <div className="flex flex-wrap gap-1.5 text-[11px] font-mono">
              {run.model_pinned && (
                <span className="rounded border border-slate-700 bg-slate-950 px-2 py-0.5 text-slate-300">
                  model: {run.model_pinned}
                </span>
              )}
              {run.pinned_bundle && (
                <span className="rounded border border-slate-700 bg-slate-950 px-2 py-0.5 text-slate-300">
                  bundle: {run.pinned_bundle}
                </span>
              )}
            </div>

            {/* Pinned Inputs (independently broker-checked!) */}
            {run.inputs.length > 0 && (
              <div className="space-y-1">
                <p className="text-[11px] font-semibold uppercase tracking-wider text-slate-500">Pinned Inputs</p>
                <div className="flex flex-wrap gap-1.5">
                  {run.inputs.map((inp, i) =>
                    inp.redacted ? (
                      <span
                        key={i}
                        className="rounded border border-amber-700/60 bg-amber-950/40 px-2 py-0.5 font-mono text-[11px] text-amber-200"
                        title={`Access denied (${inp.policy ?? "policy"})`}
                      >
                        [Redacted Input: {inp.agent_path ?? `#${i + 1}`}]
                      </span>
                    ) : (
                      <span
                        key={i}
                        className="rounded border border-slate-700 bg-slate-950 px-2 py-0.5 font-mono text-[11px] text-indigo-300"
                      >
                        {inp.pinned ?? inp.uri}
                      </span>
                    ),
                  )}
                </div>
              </div>
            )}

            {/* Expandable System Prompt */}
            <div>
              <button
                type="button"
                onClick={() => setShowSystemPrompt((v) => !v)}
                className="text-xs font-medium text-indigo-400 hover:underline"
              >
                {showSystemPrompt ? "Hide" : "Show"} Prompt &amp; System Instructions
              </button>
              {showSystemPrompt && (
                <div className="mt-2 space-y-2 rounded-lg border border-slate-800 bg-slate-950 p-3 text-xs">
                  {run.bodies_redacted ? (
                    <p className="text-amber-300">Prompt bodies redacted (requires evidence.bodies permission).</p>
                  ) : (
                    <>
                      {run.instructions && (
                        <div>
                          <p className="font-semibold text-slate-400">System Instructions</p>
                          <pre className="mt-1 whitespace-pre-wrap font-mono text-slate-300">{run.instructions}</pre>
                        </div>
                      )}
                      <div>
                        <p className="font-semibold text-slate-400">User Prompt</p>
                        <pre className="mt-1 whitespace-pre-wrap font-mono text-slate-200">{run.prompt ?? "—"}</pre>
                      </div>
                    </>
                  )}
                </div>
              )}
            </div>

            {/* Response Output with Rendered/Raw Markdown toggle */}
            <div className="border-t border-slate-800 pt-3">
              <div className="mb-2 flex items-center justify-between">
                <p className="text-xs font-semibold uppercase tracking-wider text-slate-400">Response Output</p>
                <div className="inline-flex rounded-lg border border-slate-700 bg-slate-950 p-0.5 text-xs">
                  <button
                    type="button"
                    onClick={() => setRenderMode("rendered")}
                    className={`rounded px-2 py-0.5 ${
                      renderMode === "rendered" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                    }`}
                  >
                    Rendered Markdown
                  </button>
                  <button
                    type="button"
                    onClick={() => setRenderMode("raw")}
                    className={`rounded px-2 py-0.5 ${
                      renderMode === "raw" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                    }`}
                  >
                    Raw Markdown
                  </button>
                </div>
              </div>
              {run.bodies_redacted ? (
                <div className="rounded-lg border border-amber-700/60 bg-amber-950/40 p-3 text-xs text-amber-200">
                  Response body redacted (requires <code className="font-mono">evidence.bodies</code> permission).
                </div>
              ) : run.output === null ? (
                <p className="text-xs text-slate-500">No output/response.txt recorded.</p>
              ) : renderMode === "rendered" ? (
                <div className="max-h-96 overflow-auto rounded-lg border border-slate-800 bg-slate-950/60 p-3">
                  <SafeMarkdown text={run.output} />
                </div>
              ) : (
                <pre className="max-h-96 overflow-auto whitespace-pre-wrap rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-xs text-slate-200">
                  {run.output}
                </pre>
              )}
            </div>
          </div>

          {/* Unified LLM Trace & Judge Trace Pane */}
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-1.5 text-xs">
                <button
                  type="button"
                  onClick={() => setTraceTab("llm")}
                  className={`rounded-lg px-2.5 py-1 font-medium ${
                    traceTab === "llm" ? "bg-indigo-600/30 text-indigo-200 ring-1 ring-indigo-500/50" : "text-slate-400 hover:text-white"
                  }`}
                >
                  LLM Trace ({traceData?.spans.length ?? 0})
                </button>
                <button
                  type="button"
                  onClick={() => setTraceTab("judge")}
                  className={`rounded-lg px-2.5 py-1 font-medium ${
                    traceTab === "judge" ? "bg-indigo-600/30 text-indigo-200 ring-1 ring-indigo-500/50" : "text-slate-400 hover:text-white"
                  }`}
                >
                  Judge Trace ({judgeTraceData?.judge_traces.length ?? 0})
                </button>
                {traceData?.mlflow.configured && (
                  <button
                    type="button"
                    onClick={() => setTraceTab("mlflow")}
                    className={`rounded-lg px-2.5 py-1 font-medium ${
                      traceTab === "mlflow" ? "bg-indigo-600/30 text-indigo-200 ring-1 ring-indigo-500/50" : "text-slate-400 hover:text-white"
                    }`}
                  >
                    MLflow Trace
                  </button>
                )}
              </div>
              <label className="flex items-center gap-1.5 text-xs text-slate-300">
                <input
                  type="checkbox"
                  checked={showMessages}
                  onChange={(e) => setShowMessages(e.target.checked)}
                  className="rounded border-slate-700 bg-slate-950"
                />
                View Full Messages
              </label>
            </div>

            {traceError && <p className="text-xs text-rose-300">{traceError}</p>}

            {traceTab === "llm" && traceData && (
              <SpanList
                spans={traceData.spans}
                showMessages={showMessages}
                messagesRedacted={traceData.messages_redacted}
              />
            )}

            {traceTab === "judge" && (
              <div className="space-y-3">
                {(judgeTraceData?.judge_traces ?? []).length === 0 ? (
                  <p className="text-xs text-slate-500">No linked LLM judge runs for this candidate.</p>
                ) : (
                  (judgeTraceData?.judge_traces ?? []).map((jt) =>
                    jt.redacted ? (
                      <div
                        key={jt.run_id}
                        className="rounded-lg border border-amber-700/60 bg-amber-950/40 p-3 text-xs text-amber-200"
                      >
                        Judge run <code className="font-mono">{jt.run_id}</code> redacted ({jt.reason ?? "access denied"}).
                      </div>
                    ) : (
                      <div key={jt.run_id} className="space-y-2 rounded-lg border border-slate-800 p-3">
                        <div className="flex items-center justify-between text-xs">
                          <span className="font-mono text-indigo-300">{jt.run_id}</span>
                          <span className="text-slate-400">{jt.model}</span>
                        </div>
                        <SpanList
                          spans={jt.spans ?? []}
                          showMessages={showMessages}
                          messagesRedacted={Boolean(jt.messages_redacted)}
                        />
                      </div>
                    ),
                  )
                )}
              </div>
            )}

            {traceTab === "mlflow" && traceData?.mlflow.configured && (
              <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 text-xs text-slate-300 space-y-1">
                <p className="font-semibold text-white">Linked MLflow Tracking Store</p>
                <p className="font-mono text-indigo-300">{traceData.mlflow.tracking_uri}</p>
                <p className="text-slate-400">
                  Trace ID: <code className="font-mono">{traceData.trace_id ?? "none"}</code>. Export or inspect full MLflow runs from the Evidence view.
                </p>
              </div>
            )}
          </div>
        </div>

        {/* Right: Grading, Agree-with-Judge & Inline Pairwise Carousel */}
        <div className="space-y-4 lg:col-span-5">
          {/* Scores & Assessments */}
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-3">
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-semibold text-white">Assessments &amp; Human Grading</h3>
              {run.composite_score !== null && (
                <span className="rounded-full bg-indigo-950 px-2.5 py-0.5 font-mono text-xs font-semibold text-indigo-300">
                  Composite: {run.composite_score.toFixed(3)}
                </span>
              )}
            </div>

            {run.disagree && (
              <div className="rounded-lg border border-amber-700/60 bg-amber-950/40 px-3 py-1.5 text-xs text-amber-200">
                Human and Judge assessments currently disagree on at least one criterion.
              </div>
            )}

            {/* Existing Assessments + Agree-with-Judge 1-click shortcuts */}
            <div className="space-y-2">
              {run.assessments.length === 0 ? (
                <p className="text-xs text-slate-500">No assessments recorded yet.</p>
              ) : (
                run.assessments.map((a) => (
                  <div key={a.id} className="rounded-lg border border-slate-800 bg-slate-950/70 p-2.5 text-xs space-y-1">
                    <div className="flex items-center justify-between gap-2">
                      <div className="flex items-center gap-1.5">
                        <span className="font-semibold text-white">{a.name}</span>
                        <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] uppercase text-slate-300">
                          {a.source}
                        </span>
                      </div>
                      <div className="flex items-center gap-2">
                        <span className="font-mono font-semibold text-emerald-300">{String(a.value)}</span>
                        {a.source === "judge" && (
                          <button
                            type="button"
                            disabled={savingGrade}
                            onClick={() =>
                              void handleSaveGrade(a.name, a.value, `Agreed with judge (${a.created_by ?? "judge"})`)
                            }
                            className="rounded border border-emerald-700/70 bg-emerald-950/50 px-2 py-0.5 text-[11px] text-emerald-200 hover:bg-emerald-900/60"
                          >
                            &check; Agree
                          </button>
                        )}
                      </div>
                    </div>
                    {a.rationale && <p className="text-slate-400">{a.rationale}</p>}
                  </div>
                ))
              )}
            </div>

            {/* Bulk Agree-with-all-judges shortcut */}
            {judgeAssessments.length > 1 && (
              <button
                type="button"
                disabled={savingGrade}
                onClick={async () => {
                  setSavingGrade(true);
                  setGradeNotice(null);
                  try {
                    await Promise.all(
                      judgeAssessments.map((ja) =>
                        createEvalAssessment({
                          target_kind: "run",
                          target_id: run.run_id,
                          name: ja.name,
                          value: ja.value,
                          rationale: `Agreed with judge (${ja.created_by ?? "judge"})`,
                          source: "human",
                        }),
                      ),
                    );
                    setGradeNotice(`Agreed with ${judgeAssessments.length} judge assessments.`);
                    onRefresh();
                  } catch (err) {
                    if (err instanceof ApiError && err.status === 401) {
                      onAuthExpired();
                      return;
                    }
                    setGradeNotice(
                      err instanceof Error ? err.message : "Failed to save bulk judge agreement.",
                    );
                  } finally {
                    setSavingGrade(false);
                  }
                }}
                className="w-full rounded-lg border border-emerald-700/70 bg-emerald-950/40 px-3 py-1.5 text-xs font-medium text-emerald-200 hover:bg-emerald-900/50 disabled:opacity-50"
              >
                {savingGrade
                  ? "Saving..."
                  : `✓ Agree with All Judge Criteria (${judgeAssessments.length})`}
              </button>
            )}

            {/* Inline Human Grading Form */}
            <form
              onSubmit={(e) => {
                e.preventDefault();
                void handleSaveGrade(gradeMetric.trim(), gradeValue.trim(), gradeRationale.trim());
              }}
              className="space-y-2 border-t border-slate-800 pt-3"
            >
              <p className="text-xs font-semibold text-slate-300">Record Human Grade</p>
              <div className="grid grid-cols-2 gap-2">
                <input
                  value={gradeMetric}
                  onChange={(e) => setGradeMetric(e.target.value)}
                  placeholder="Criterion (e.g. accuracy)"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  required
                />
                <input
                  value={gradeValue}
                  onChange={(e) => setGradeValue(e.target.value)}
                  placeholder="Score (0-1, true/false)"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  required
                />
              </div>
              <textarea
                value={gradeRationale}
                onChange={(e) => setGradeRationale(e.target.value)}
                rows={2}
                placeholder="Optional rationale..."
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
              />
              <button
                type="submit"
                disabled={savingGrade}
                className="rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
              >
                {savingGrade ? "Saving..." : "Save Human Grade"}
              </button>
              {gradeNotice && <p className="text-xs text-emerald-300">{gradeNotice}</p>}
            </form>
          </div>

          {/* Inline Pairwise Comparisons Carousel */}
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-3">
            <div className="flex items-center justify-between">
              <h3 className="text-sm font-semibold text-white">Pairwise Comparisons</h3>
              {alternatives.length > 0 && (
                <div className="flex items-center gap-1.5 text-xs">
                  <button
                    type="button"
                    onClick={() => setAltIdx((p) => (p - 1 + alternatives.length) % alternatives.length)}
                    className="rounded border border-slate-700 px-2 py-0.5 text-slate-300 hover:border-indigo-500"
                  >
                    &larr;
                  </button>
                  <span className="font-mono text-slate-400">
                    {(altIdx % alternatives.length) + 1} / {alternatives.length}
                  </span>
                  <button
                    type="button"
                    onClick={() => setAltIdx((p) => (p + 1) % alternatives.length)}
                    className="rounded border border-slate-700 px-2 py-0.5 text-slate-300 hover:border-indigo-500"
                  >
                    &rarr;
                  </button>
                </div>
              )}
            </div>

            {!currentAlt ? (
              <p className="text-xs text-slate-500">No alternative setup outputs for this question in the current slice.</p>
            ) : (
              <div className="space-y-2.5">
                <div className="flex items-center justify-between text-xs">
                  <span className="font-medium text-indigo-300">
                    Alternative: {currentAlt.setup} ({currentAlt.model})
                  </span>
                  <span className="font-mono text-[11px] text-slate-500">{currentAlt.run_id}</span>
                </div>
                {currentAlt.bodies_redacted ? (
                  <div className="rounded-lg border border-amber-700/60 bg-amber-950/40 p-2.5 text-xs text-amber-200">
                    Alternative output redacted (requires evidence.bodies).
                  </div>
                ) : (
                  <div className="max-h-48 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-2.5 text-xs text-slate-200 whitespace-pre-wrap">
                    {currentAlt.output ?? "No output recorded."}
                  </div>
                )}
                <div className="grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    disabled={votingPair}
                    onClick={() => void handlePairwiseVote("a")}
                    className="rounded-lg border border-emerald-700/70 bg-emerald-950/50 px-2.5 py-1.5 text-xs font-medium text-emerald-200 hover:bg-emerald-900/60"
                  >
                    Current Better
                  </button>
                  <button
                    type="button"
                    disabled={votingPair}
                    onClick={() => void handlePairwiseVote("b")}
                    className="rounded-lg border border-indigo-700/70 bg-indigo-950/50 px-2.5 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900/60"
                  >
                    Alternative Better
                  </button>
                  <button
                    type="button"
                    disabled={votingPair}
                    onClick={() => void handlePairwiseVote("tie")}
                    className="rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
                  >
                    Tie
                  </button>
                  <button
                    type="button"
                    disabled={votingPair}
                    onClick={() => void handlePairwiseVote("both_bad")}
                    className="rounded-lg border border-rose-800/70 bg-rose-950/50 px-2.5 py-1.5 text-xs font-medium text-rose-200 hover:bg-rose-900/60"
                  >
                    Both Bad
                  </button>
                </div>
                {pairNotice && <p className="text-xs text-emerald-300">{pairNotice}</p>}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
