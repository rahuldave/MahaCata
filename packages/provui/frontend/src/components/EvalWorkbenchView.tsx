import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ApiError,
  cancelJob,
  createEvalAssessment,
  createEvalPairwise,
  deleteEvalAssessment,
  enqueueEvalJudge,
  enqueueEvalMlflowBatch,
  enqueueEvalSweep,
  fetchEvalAssessments,
  fetchEvalLeaderboard,
  fetchEvalPairwise,
  fetchExperiments,
  streamSse,
} from "../api";
import type {
  EvalAssessment,
  EvalAssessmentsResponse,
  EvalLeaderboardResponse,
  EvalPairwiseResponse,
  ExperimentSummary,
  JobRecord,
  LiveFeedItem,
} from "../types";
import { runPath } from "../urlState";

type EvalTab = "leaderboard" | "sweeps" | "assessments" | "pairwise";

interface EvalWorkbenchViewProps {
  initialTab: string;
  initialExperiment: string;
  defaultOrg: string;
  defaultActor: string;
  mlflowConfigured: boolean;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const VALID_TABS: readonly { id: EvalTab; label: string }[] = [
  { id: "leaderboard", label: "Leaderboard & Cost" },
  { id: "sweeps", label: "Sweeps & DAGs" },
  { id: "assessments", label: "Assessments & Agreement" },
  { id: "pairwise", label: "Pairwise Arena" },
];

function defaultSweepYaml(org: string, experimentUri: string): string {
  const expLine = experimentUri ? `experiment: ${experimentUri}\n` : "";
  return `run:
  org: ${org}
  domain: eval
  env: dev
  bundle_scheme: run
${expLine}setups:
  - name: wb-sweep-mini
    backend: litellm
    model: openai/gpt-4o-mini
    instructions: Answer concisely from staged evidence.
  - name: wb-sweep-sonnet
    backend: litellm
    model: anthropic/claude-sonnet-4
    instructions: Answer with exact figures and short rationale.
questions:
  - id: extract
    prompt: Extract Q4 2025 restated revenue and operating margin.
    mock_response: Q4 2025 restated revenue was $45M with 19% operating margin.
  - id: verify
    prompt: Verify the extracted figures in one audit sentence.
    depends_on: [extract]
    mock_response: Verified Q4 revenue $45M and 19% operating margin.
`;
}

function parseDagEdgesFromYaml(yamlText: string): Array<{ id: string; deps: string[] }> {
  const nodes: Array<{ id: string; deps: string[] }> = [];
  const lines = yamlText.split("\n");
  let inQuestions = false;
  let current: { id: string; deps: string[] } | null = null;
  for (const raw of lines) {
    const trimmed = raw.trim();
    if (/^questions:\s*$/.test(trimmed)) {
      inQuestions = true;
      continue;
    }
    if (inQuestions && /^[a-z_]+:/.test(raw) && !raw.startsWith(" ")) {
      inQuestions = false;
      continue;
    }
    if (!inQuestions) continue;
    const idMatch = trimmed.match(/^-\s*id:\s*["']?([^"'\s#]+)["']?/);
    if (idMatch) {
      current = { id: idMatch[1], deps: [] };
      nodes.push(current);
      continue;
    }
    const inlineDep = trimmed.match(/^depends_on:\s*\[([^\]]*)\]/);
    if (inlineDep && current) {
      current.deps = inlineDep[1]
        .split(",")
        .map((s) => s.trim().replace(/^["']|["']$/g, ""))
        .filter(Boolean);
    }
  }
  return nodes;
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

export function EvalWorkbenchView({
  initialTab,
  initialExperiment,
  defaultOrg,
  mlflowConfigured,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: EvalWorkbenchViewProps) {
  const safeInitialTab: EvalTab = VALID_TABS.some((t) => t.id === initialTab) ? (initialTab as EvalTab) : "leaderboard";
  const [activeTab, setActiveTab] = useState<EvalTab>(safeInitialTab);
  const [experiments, setExperiments] = useState<ExperimentSummary[]>([]);
  const [selectedExp, setSelectedExp] = useState<string>(initialExperiment);
  const [groupBy, setGroupBy] = useState<"agent" | "model">("agent");
  const [eloGroupBy, setEloGroupBy] = useState<"agent" | "model" | "run">("agent");

  const [leaderboard, setLeaderboard] = useState<EvalLeaderboardResponse | null>(null);
  const [assessmentsData, setAssessmentsData] = useState<EvalAssessmentsResponse | null>(null);
  const [pairwiseData, setPairwiseData] = useState<EvalPairwiseResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Sweep launcher state
  const [sweepYaml, setSweepYaml] = useState<string>(() => defaultSweepYaml(defaultOrg, initialExperiment));
  const [skipExisting, setSkipExisting] = useState<boolean>(true);
  const [activeJob, setActiveJob] = useState<JobRecord | null>(null);
  const [jobEvents, setJobEvents] = useState<LiveFeedItem[]>([]);
  const [jobRunning, setJobRunning] = useState(false);
  const sseAbortRef = useRef<AbortController | null>(null);

  // Inline human assessment state
  const [gradeRunId, setGradeRunId] = useState<string>("");
  const [gradeMetric, setGradeMetric] = useState<string>("accuracy");
  const [gradeValue, setGradeValue] = useState<string>("0.9");
  const [gradeRationale, setGradeRationale] = useState<string>("");
  const [submittingGrade, setSubmittingGrade] = useState(false);

  // Judge launcher state
  const [judgeMetric, setJudgeMetric] = useState<string>("contains_45m");
  const [judgeMode, setJudgeMode] = useState<"contains" | "regex" | "llm">("contains");
  const [judgeContains, setJudgeContains] = useState<string>("45M");
  const [judgeRegex, setJudgeRegex] = useState<string>("\\$45M|45 million");
  const [judgeModel, setJudgeModel] = useState<string>("openai/gpt-4o-mini");
  const [judgeRubric, setJudgeRubric] = useState<string>("Verify restated Q4 revenue figure appears accurately.");

  // Pairwise rationale state
  const [pairRationale, setPairRationale] = useState<string>("");
  const [voting, setVoting] = useState(false);

  useEffect(() => {
    setActiveTab(VALID_TABS.some((t) => t.id === initialTab) ? (initialTab as EvalTab) : "leaderboard");
  }, [initialTab]);

  useEffect(() => {
    setSelectedExp(initialExperiment);
  }, [initialExperiment]);

  useEffect(() => {
    return () => {
      sseAbortRef.current?.abort();
    };
  }, []);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Evaluation request failed.");
    },
    [onAuthExpired],
  );

  useEffect(() => {
    let active = true;
    fetchExperiments()
      .then((res) => {
        if (active) setExperiments(res.experiments);
      })
      .catch((err) => {
        if (active) handleApiError(err);
      });
    return () => {
      active = false;
    };
  }, [handleApiError]);

  const loadTabData = useCallback(async () => {
    setLoading(true);
    setError(null);
    const exp = selectedExp || undefined;
    try {
      if (activeTab === "leaderboard") {
        const res = await fetchEvalLeaderboard({ experiment: exp, group_by: groupBy });
        setLeaderboard(res);
      } else if (activeTab === "assessments") {
        const res = await fetchEvalAssessments({ experiment: exp, include_runs: true });
        setAssessmentsData(res);
        setGradeRunId((prev) =>
          res.runs.some((r) => r.run_id === prev) ? prev : (res.runs[0]?.run_id ?? ""),
        );
      } else if (activeTab === "pairwise") {
        const res = await fetchEvalPairwise({ experiment: exp, group_by: eloGroupBy });
        setPairwiseData(res);
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setLoading(false);
    }
  }, [activeTab, selectedExp, groupBy, eloGroupBy, handleApiError]);

  useEffect(() => {
    if (activeTab !== "sweeps") {
      void loadTabData();
    }
  }, [activeTab, loadTabData]);

  const followJobStream = useCallback(
    (job: JobRecord, onFinished?: () => void) => {
      sseAbortRef.current?.abort();
      const ctrl = new AbortController();
      sseAbortRef.current = ctrl;
      setActiveJob(job);
      setJobEvents([]);
      setJobRunning(true);
      let finished = false;
      const finishOnce = () => {
        if (finished) return;
        finished = true;
        setJobRunning(false);
        onFinished?.();
      };
      void streamSse(
        `/api/v1/jobs/${encodeURIComponent(job.job_id)}/events`,
        {
          onItem: (item) => {
            setJobEvents((prev) => [...prev, item]);
            if (item.type === "done") {
              const finalStatus = (item.status as JobRecord["status"]) ?? "completed";
              setActiveJob((prev) => (prev ? { ...prev, status: finalStatus } : prev));
              if (finalStatus === "failed" || finalStatus === "error") {
                setError(`Job ${job.job_id} finished with status: ${finalStatus}`);
              }
              finishOnce();
            }
          },
          onDone: () => {
            finishOnce();
          },
          onError: (err) => {
            setJobRunning(false);
            handleApiError(err);
          },
        },
        { signal: ctrl.signal },
      );
    },
    [handleApiError],
  );

  const switchTab = (tab: EvalTab) => {
    setActiveTab(tab);
    setNotice(null);
    const params = new URLSearchParams();
    params.set("tab", tab);
    if (selectedExp) params.set("experiment", selectedExp);
    onNavigate(`/evaluations?${params.toString()}`, { replace: true });
  };

  const handleLaunchSweep = async () => {
    setError(null);
    setNotice(null);
    try {
      const res = await enqueueEvalSweep({ sweep_yaml: sweepYaml, skip_existing: skipExisting });
      setNotice(`Enqueued sweep job ${res.job.job_id}`);
      followJobStream(res.job);
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleCancelActiveJob = async () => {
    if (!activeJob) return;
    try {
      const res = await cancelJob(activeJob.job_id);
      setActiveJob(res.job);
      setJobRunning(false);
      setNotice(`Cancelled job ${res.job.job_id}`);
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleSubmitGrade = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!gradeRunId || !gradeMetric.trim()) return;
    setSubmittingGrade(true);
    setError(null);
    setNotice(null);
    try {
      await createEvalAssessment({
        target_kind: "run",
        target_id: gradeRunId,
        name: gradeMetric.trim(),
        value: gradeValue,
        rationale: gradeRationale.trim() || undefined,
        source: "human",
        metadata: { scale_min: 0.0, scale_max: 1.0 },
      });
      setGradeRationale("");
      setNotice(`Recorded human assessment ${gradeMetric.trim()}=${gradeValue} on ${gradeRunId}`);
      await loadTabData();
    } catch (err) {
      handleApiError(err);
    } finally {
      setSubmittingGrade(false);
    }
  };

  const handleDeleteAssessment = async (asmt: EvalAssessment) => {
    setError(null);
    try {
      await deleteEvalAssessment(asmt.id);
      setNotice(`Deleted assessment ${asmt.id}`);
      await loadTabData();
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleLaunchJudge = async () => {
    setError(null);
    setNotice(null);
    const runIds = selectedExp ? undefined : (assessmentsData?.runs ?? []).slice(0, 10).map((r) => r.run_id);
    try {
      const res = await enqueueEvalJudge({
        experiment: selectedExp || undefined,
        run_ids: runIds,
        metric_name: judgeMetric.trim(),
        rubric: judgeRubric.trim(),
        mode: judgeMode,
        contains: judgeMode === "contains" ? judgeContains : undefined,
        regex: judgeMode === "regex" ? judgeRegex : undefined,
        model: judgeMode === "llm" ? judgeModel : undefined,
      });
      setNotice(`Enqueued judge job ${res.job.job_id}`);
      followJobStream(res.job, () => void loadTabData());
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleMlflowBatch = async () => {
    setError(null);
    setNotice(null);
    const runIds = selectedExp
      ? undefined
      : (leaderboard?.rows ?? []).flatMap((r) => r.sample_run_ids).slice(0, 10);
    try {
      const res = await enqueueEvalMlflowBatch({
        experiment: selectedExp || undefined,
        run_ids: runIds,
        level: "usage",
      });
      setNotice(`Enqueued MLflow batch copy job ${res.job.job_id}`);
      followJobStream(res.job);
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleVote = async (winner: "a" | "b" | "tie" | "both_bad") => {
    const pair = pairwiseData?.next_pair;
    if (!pair) return;
    setVoting(true);
    setError(null);
    setNotice(null);
    try {
      await createEvalPairwise({
        run_a: pair.candidate_a.run_id,
        run_b: pair.candidate_b.run_id,
        winner,
        experiment: pair.experiment,
        question_key: pair.question_key,
        rationale: pairRationale.trim() || undefined,
      });
      setPairRationale("");
      setNotice(`Recorded blind vote (${winner}) and updated Elo ratings.`);
      await loadTabData();
    } catch (err) {
      handleApiError(err);
    } finally {
      setVoting(false);
    }
  };

  const dagNodes = useMemo(() => parseDagEdgesFromYaml(sweepYaml), [sweepYaml]);

  const filteredRows = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    const rows = leaderboard?.rows ?? [];
    if (!q) return rows;
    return rows.filter(
      (r) =>
        (r.agent_id ?? "").toLowerCase().includes(q) ||
        (r.model ?? "").toLowerCase().includes(q) ||
        (r.experiment_id ?? "").toLowerCase().includes(q),
    );
  }, [leaderboard?.rows, searchQuery]);

  const assessmentsByRun = useMemo(() => {
    const map = new Map<string, EvalAssessment[]>();
    for (const a of assessmentsData?.assessments ?? []) {
      if (a.target_kind !== "run") continue;
      const list = map.get(a.target_id) ?? [];
      list.push(a);
      map.set(a.target_id, list);
    }
    return map;
  }, [assessmentsData?.assessments]);

  return (
    <section className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Evaluation Workbench</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">Evaluations, Sweeps &amp; Blind Arena</h1>
          <p className="mt-1 text-sm text-slate-400">
            Compare model cost, cache savings, composite scores, human/judge agreement and Elo ratings over immutable
            runs.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <label className="flex items-center gap-2 text-xs text-slate-400">
            <span>Experiment</span>
            <select
              aria-label="Filter by Experiment"
              value={selectedExp}
              onChange={(e) => {
                const nextExp = e.target.value;
                setSelectedExp(nextExp);
                const params = new URLSearchParams();
                params.set("tab", activeTab);
                if (nextExp) params.set("experiment", nextExp);
                onNavigate(`/evaluations?${params.toString()}`, { replace: true });
              }}
              className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-sm text-white focus:border-indigo-500 focus:outline-none"
            >
              <option value="">All experiments</option>
              {experiments.map((exp) => (
                <option key={exp.uri} value={exp.uri}>
                  {exp.uri}
                </option>
              ))}
            </select>
          </label>
          <button
            type="button"
            onClick={() => void loadTabData()}
            className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-200 hover:border-indigo-500"
          >
            Refresh
          </button>
        </div>
      </div>

      {/* Four-tab strip */}
      <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-2">
        {VALID_TABS.map((t) => {
          const active = activeTab === t.id;
          return (
            <button
              key={t.id}
              role="tab"
              aria-selected={active}
              type="button"
              onClick={() => switchTab(t.id)}
              className={`rounded-lg px-3.5 py-2 text-sm font-medium transition ${
                active
                  ? "bg-indigo-600/25 text-indigo-200 ring-1 ring-indigo-500/50"
                  : "text-slate-400 hover:bg-slate-800/70 hover:text-white"
              }`}
            >
              {t.label}
            </button>
          );
        })}
      </div>

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}
      {notice && (
        <div className="rounded-lg border border-emerald-800 bg-emerald-950/50 px-4 py-3 text-sm text-emerald-200">
          {notice}
        </div>
      )}

      {/* Shared Live Job Stream visible across Leaderboard, Sweeps and Assessments */}
      {activeJob && (
        <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <h3 className="text-sm font-semibold text-white">Live Job Stream ({activeJob.kind})</h3>
              <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-indigo-300">
                {activeJob.status}
              </span>
              <span className="font-mono text-[11px] text-slate-400">{activeJob.job_id}</span>
            </div>
            <div className="flex items-center gap-2">
              {jobRunning && (
                <button
                  type="button"
                  onClick={() => void handleCancelActiveJob()}
                  className="rounded border border-rose-700 px-2.5 py-1 text-xs text-rose-300 hover:bg-rose-950/60"
                >
                  Cancel
                </button>
              )}
              {!jobRunning && (
                <button
                  type="button"
                  onClick={() => setActiveJob(null)}
                  className="rounded border border-slate-700 px-2.5 py-1 text-xs text-slate-400 hover:text-white"
                >
                  Dismiss
                </button>
              )}
            </div>
          </div>
          <ul className="mt-2 max-h-48 space-y-1 overflow-y-auto font-mono text-[11px]">
            {jobEvents.map((ev, idx) => {
              const rid = typeof ev.run_id === "string" ? ev.run_id : null;
              return (
                <li key={idx} className="rounded bg-slate-950 px-2 py-1 text-slate-300">
                  <span className="text-indigo-400">[{String(ev.type)}]</span>{" "}
                  {ev.setup ? `${String(ev.setup)} / ${String(ev.question)} (${String(ev.status)}) ` : ""}
                  {ev.skipped ? "(gap-filled) " : ""}
                  {ev.error ? <span className="text-rose-300">{String(ev.error)} </span> : null}
                  {rid && (
                    <button
                      type="button"
                      onClick={() => onNavigate(runPath(rid))}
                      className="text-indigo-300 underline hover:text-indigo-200"
                    >
                      {rid}
                    </button>
                  )}
                </li>
              );
            })}
          </ul>
        </div>
      )}

      {/* TAB 1: Leaderboard & Cost */}
      {activeTab === "leaderboard" && (
        <div className="space-y-6">
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
              <p className="text-xs uppercase tracking-wider text-slate-400">Runs</p>
              <p className="mt-1 text-2xl font-semibold text-white">{leaderboard?.totals.total_runs ?? 0}</p>
            </div>
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
              <p className="text-xs uppercase tracking-wider text-slate-400">Total Cost</p>
              <p className="mt-1 text-2xl font-semibold text-white">
                {formatUsd(leaderboard?.totals.cost.total_cost_usd ?? 0)}
              </p>
            </div>
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
              <p className="text-xs uppercase tracking-wider text-slate-400">Cache Savings</p>
              <p className="mt-1 text-2xl font-semibold text-emerald-400">
                {formatUsd(leaderboard?.totals.cost.saved_cache_cost_usd ?? 0)}
              </p>
            </div>
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
              <p className="text-xs uppercase tracking-wider text-slate-400">Latency p50 / p95</p>
              <p className="mt-1 text-xl font-semibold text-white">
                {formatMs(leaderboard?.totals.latency_ms.p50 ?? null)} /{" "}
                {formatMs(leaderboard?.totals.latency_ms.p95 ?? null)}
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-2 text-xs">
              <span className="text-slate-400">Elo grouping:</span>
              {(["agent", "model"] as const).map((g) => (
                <button
                  key={g}
                  type="button"
                  onClick={() => setGroupBy(g)}
                  className={`rounded-md px-2.5 py-1 font-medium ${
                    groupBy === g ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
                  }`}
                >
                  {g}
                </button>
              ))}
            </div>
            {mlflowConfigured && (
              <button
                type="button"
                onClick={() => void handleMlflowBatch()}
                className="rounded-lg border border-indigo-600/60 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900/60"
              >
                Batch copy to MLflow (usage)
              </button>
            )}
          </div>

          <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
            <table className="min-w-full divide-y divide-slate-800 text-left text-sm">
              <thead className="bg-slate-900/90 text-xs uppercase text-slate-400">
                <tr>
                  <th className="px-4 py-3">Agent / Setup</th>
                  <th className="px-4 py-3">Model</th>
                  <th className="px-4 py-3">Composite</th>
                  <th className="px-4 py-3">Elo</th>
                  <th className="px-4 py-3">Runs</th>
                  <th className="px-4 py-3">Cost</th>
                  <th className="px-4 py-3">p50 / p95</th>
                  <th className="px-4 py-3">Evidence</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/80">
                {loading && (
                  <tr>
                    <td colSpan={8} className="px-4 py-6 text-center text-slate-400">
                      Loading leaderboard...
                    </td>
                  </tr>
                )}
                {!loading && filteredRows.length === 0 && (
                  <tr>
                    <td colSpan={8} className="px-4 py-6 text-center text-slate-500">
                      No evaluated runs match the active filters.
                    </td>
                  </tr>
                )}
                {!loading &&
                  filteredRows.map((row, idx) => (
                    <tr key={`${row.agent_id}-${row.model}-${idx}`} className="hover:bg-slate-800/40">
                      <td className="px-4 py-3 font-mono text-xs text-white">{row.agent_id ?? "—"}</td>
                      <td className="px-4 py-3 font-mono text-xs text-slate-300">{row.model ?? "—"}</td>
                      <td className="px-4 py-3 font-semibold text-indigo-300">
                        {row.composite_score !== null ? `${(row.composite_score * 100).toFixed(1)}%` : "—"}
                      </td>
                      <td className="px-4 py-3 text-amber-300">
                        {row.elo_rating !== null ? `${row.elo_rating.toFixed(1)} (${row.elo_matches})` : "—"}
                      </td>
                      <td className="px-4 py-3 text-slate-300">
                        {row.completed}/{row.runs}
                      </td>
                      <td className="px-4 py-3 font-mono text-xs text-slate-200">{formatUsd(row.cost_usd)}</td>
                      <td className="px-4 py-3 font-mono text-xs text-slate-400">
                        {formatMs(row.latency_p50_ms)} / {formatMs(row.latency_p95_ms)}
                      </td>
                      <td className="px-4 py-3">
                        <div className="flex flex-wrap gap-1.5">
                          {row.sample_run_ids.slice(0, 2).map((rid) => (
                            <button
                              key={rid}
                              type="button"
                              onClick={() => onNavigate(runPath(rid))}
                              className="rounded border border-slate-700 px-2 py-0.5 font-mono text-[11px] text-indigo-300 hover:border-indigo-400"
                            >
                              {rid.slice(-8)}
                            </button>
                          ))}
                        </div>
                      </td>
                    </tr>
                  ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* TAB 2: Sweeps & DAGs */}
      {activeTab === "sweeps" && (
        <div className="grid gap-6 lg:grid-cols-3">
          <div className="space-y-4 lg:col-span-2">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-base font-semibold text-white">Sweep YAML Launcher</h2>
                <label className="flex items-center gap-2 text-xs text-slate-300">
                  <input
                    type="checkbox"
                    checked={skipExisting}
                    onChange={(e) => setSkipExisting(e.target.checked)}
                    className="rounded border-slate-600 bg-slate-950"
                  />
                  Idempotent gap-fill (reuse matching completed runs)
                </label>
              </div>
              <textarea
                aria-label="Sweep YAML specification"
                value={sweepYaml}
                onChange={(e) => setSweepYaml(e.target.value)}
                rows={18}
                className="mt-3 w-full rounded-lg border border-slate-700 bg-slate-950 p-3 font-mono text-xs text-slate-100 focus:border-indigo-500 focus:outline-none"
              />
              <div className="mt-4 flex items-center gap-3">
                <button
                  type="button"
                  disabled={jobRunning}
                  onClick={() => void handleLaunchSweep()}
                  className="rounded-lg bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                >
                  {jobRunning ? "Sweep running..." : "Launch Sweep"}
                </button>
                {jobRunning && activeJob && (
                  <button
                    type="button"
                    onClick={() => void handleCancelActiveJob()}
                    className="rounded-lg border border-rose-700 px-3 py-2 text-xs font-medium text-rose-300 hover:bg-rose-950/60"
                  >
                    Cancel Job
                  </button>
                )}
              </div>
            </div>
          </div>

          <div className="space-y-4">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h3 className="text-sm font-semibold text-white">Question DAG Preview</h3>
              {dagNodes.length === 0 ? (
                <p className="mt-2 text-xs text-slate-500">Add questions to preview depends_on order.</p>
              ) : (
                <ol className="mt-3 space-y-2">
                  {dagNodes.map((n, i) => (
                    <li
                      key={`${n.id}-${i}`}
                      className="rounded-lg border border-slate-800 bg-slate-950 px-3 py-2 text-xs text-slate-200"
                    >
                      <span className="font-mono font-semibold text-indigo-300">
                        {i + 1}. {n.id}
                      </span>
                      {n.deps.length > 0 && (
                        <span className="ml-2 text-slate-400">&larr; depends_on: {n.deps.join(", ")}</span>
                      )}
                    </li>
                  ))}
                </ol>
              )}
              <button
                type="button"
                onClick={() => setSweepYaml(defaultSweepYaml(defaultOrg, selectedExp))}
                className="mt-3 rounded border border-slate-700 px-2.5 py-1 text-xs text-slate-300 hover:border-indigo-500"
              >
                Reset YAML template
              </button>
            </div>
          </div>
        </div>
      )}

      {/* TAB 3: Assessments & Agreement */}
      {activeTab === "assessments" && (
        <div className="space-y-6">
          {/* Cohen's kappa + confusion matrices */}
          {Object.keys(assessmentsData?.agreement ?? {}).length > 0 && (
            <div className="grid gap-4 md:grid-cols-2">
              {Object.entries(assessmentsData?.agreement ?? {}).map(([metric, stat]) => (
                <div key={metric} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <div className="flex items-baseline justify-between">
                    <h3 className="text-sm font-semibold text-white">Agreement: {metric}</h3>
                    <span className="font-mono text-sm font-semibold text-emerald-400">
                      &kappa; = {stat.kappa !== null ? stat.kappa.toFixed(3) : "n/a"} (n={stat.n})
                    </span>
                  </div>
                  <p className="mt-1 text-xs text-slate-400">
                    Observed {stat.observed_agreement !== null ? `${(stat.observed_agreement * 100).toFixed(1)}%` : "n/a"}{" "}
                    vs chance {stat.expected_agreement !== null ? `${(stat.expected_agreement * 100).toFixed(1)}%` : "n/a"}
                  </p>
                  {stat.labels.length > 0 && (
                    <table className="mt-3 w-full border-collapse text-center font-mono text-xs">
                      <thead>
                        <tr className="text-slate-400">
                          <th className="border border-slate-800 px-2 py-1 text-left">Human \ Judge</th>
                          {stat.labels.map((lbl) => (
                            <th key={lbl} className="border border-slate-800 px-2 py-1">
                              {lbl}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {stat.labels.map((lbl) => (
                          <tr key={lbl}>
                            <td className="border border-slate-800 px-2 py-1 text-left text-slate-300">{lbl}</td>
                            {stat.labels.map((colLbl) => {
                              const cell = stat.confusion_matrix?.[lbl]?.[colLbl] ?? 0;
                              return (
                                <td
                                  key={colLbl}
                                  className={`border border-slate-800 px-2 py-1 ${
                                    lbl === colLbl && cell > 0 ? "bg-emerald-950/60 text-emerald-300" : "text-slate-300"
                                  }`}
                                >
                                  {cell}
                                </td>
                              );
                            })}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  )}
                </div>
              ))}
            </div>
          )}

          {/* Automated Judge Pass + Inline Human Grade */}
          <div className="grid gap-4 lg:grid-cols-2">
            <form onSubmit={handleSubmitGrade} className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h3 className="text-sm font-semibold text-white">Record Human Assessment</h3>
              <div className="grid gap-3 sm:grid-cols-3">
                <select
                  aria-label="Target Run"
                  value={gradeRunId}
                  onChange={(e) => setGradeRunId(e.target.value)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white"
                >
                  {(assessmentsData?.runs ?? []).map((r) => (
                    <option key={r.run_id} value={r.run_id}>
                      {r.run_id}
                    </option>
                  ))}
                </select>
                <input
                  type="text"
                  value={gradeMetric}
                  onChange={(e) => setGradeMetric(e.target.value)}
                  placeholder="metric name"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                />
                <input
                  type="text"
                  value={gradeValue}
                  onChange={(e) => setGradeValue(e.target.value)}
                  placeholder="score / true / label"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                />
              </div>
              <input
                type="text"
                value={gradeRationale}
                onChange={(e) => setGradeRationale(e.target.value)}
                placeholder="Optional rationale..."
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
              />
              <button
                type="submit"
                disabled={submittingGrade || !gradeRunId}
                className="rounded-lg bg-indigo-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
              >
                Save Human Grade
              </button>
            </form>

            <div className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h3 className="text-sm font-semibold text-white">Run Automated Judge Pass</h3>
              <div className="grid gap-3 sm:grid-cols-3">
                <input
                  type="text"
                  value={judgeMetric}
                  onChange={(e) => setJudgeMetric(e.target.value)}
                  placeholder="metric name"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                />
                <select
                  aria-label="Judge Mode"
                  value={judgeMode}
                  onChange={(e) => setJudgeMode(e.target.value as "contains" | "regex" | "llm")}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                >
                  <option value="contains">Deterministic contains</option>
                  <option value="regex">Deterministic regex</option>
                  <option value="llm">LLM-as-judge</option>
                </select>
                {judgeMode === "contains" && (
                  <input
                    type="text"
                    value={judgeContains}
                    onChange={(e) => setJudgeContains(e.target.value)}
                    placeholder="substring"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  />
                )}
                {judgeMode === "regex" && (
                  <input
                    type="text"
                    value={judgeRegex}
                    onChange={(e) => setJudgeRegex(e.target.value)}
                    placeholder="regex pattern"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  />
                )}
                {judgeMode === "llm" && (
                  <input
                    type="text"
                    value={judgeModel}
                    onChange={(e) => setJudgeModel(e.target.value)}
                    placeholder="openai/gpt-4o-mini"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  />
                )}
              </div>
              <input
                type="text"
                value={judgeRubric}
                onChange={(e) => setJudgeRubric(e.target.value)}
                placeholder="Rubric description"
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
              />
              <button
                type="button"
                disabled={jobRunning}
                onClick={() => void handleLaunchJudge()}
                className="rounded-lg border border-indigo-500/70 bg-indigo-950/70 px-3.5 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900/60 disabled:opacity-50"
              >
                Run Judge Job
              </button>
            </div>
          </div>

          {/* Score Grid */}
          <div className="space-y-3">
            {(assessmentsData?.runs ?? []).map((run) => {
              const items = assessmentsByRun.get(run.run_id) ?? [];
              return (
                <div key={run.run_id} className="rounded-xl border border-slate-800 bg-slate-900 p-4">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2">
                      <button
                        type="button"
                        onClick={() => onNavigate(runPath(run.run_id))}
                        className="font-mono text-xs font-semibold text-indigo-300 hover:underline"
                      >
                        {run.run_id}
                      </button>
                      <span className="text-xs text-slate-400">{run.agent_id}</span>
                      <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-slate-300">
                        {run.model}
                      </span>
                    </div>
                    <button
                      type="button"
                      onClick={() => setGradeRunId(run.run_id)}
                      className="text-xs text-indigo-400 hover:text-indigo-300"
                    >
                      Grade this run
                    </button>
                  </div>
                  {run.output && (
                    <p className="mt-2 line-clamp-3 rounded bg-slate-950 px-3 py-2 font-mono text-xs text-slate-300">
                      {run.output}
                    </p>
                  )}
                  <div className="mt-3 flex flex-wrap gap-2">
                    {items.length === 0 ? (
                      <span className="text-xs text-slate-500">No assessments yet.</span>
                    ) : (
                      items.map((a) => (
                        <span
                          key={a.id}
                          className="inline-flex items-center gap-1.5 rounded-full border border-slate-700 bg-slate-800/80 px-2.5 py-0.5 text-xs text-slate-200"
                        >
                          <span className="font-semibold text-indigo-300">{a.name}</span>
                          <span>=</span>
                          <span className="font-mono">{String(a.value)}</span>
                          <span className="text-[10px] text-slate-400">({a.source})</span>
                          <button
                            type="button"
                            aria-label={`Delete assessment ${a.id}`}
                            onClick={() => void handleDeleteAssessment(a)}
                            className="ml-1 text-slate-400 hover:text-rose-400"
                          >
                            &times;
                          </button>
                        </span>
                      ))
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {/* TAB 4: Pairwise Arena */}
      {activeTab === "pairwise" && (
        <div className="space-y-6">
          {/* Blind A/B voting card */}
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
            <h2 className="text-base font-semibold text-white">Blind Pairwise A/B Arena</h2>
            {!pairwiseData?.next_pair ? (
              <p className="mt-3 text-sm text-slate-400">
                All eligible pairs in this scope have already been voted on. Run a new sweep or switch experiments to
                continue voting.
              </p>
            ) : (
              <div className="mt-4 space-y-4">
                {pairwiseData.next_pair.prompt && (
                  <p className="rounded-lg border border-slate-800 bg-slate-950 px-3 py-2 text-xs text-slate-300">
                    <span className="font-semibold text-indigo-300">Prompt:</span> {pairwiseData.next_pair.prompt}
                  </p>
                )}
                <div className="grid gap-4 md:grid-cols-2">
                  <div className="rounded-lg border border-slate-700 bg-slate-950 p-4">
                    <p className="text-xs font-semibold uppercase tracking-wider text-indigo-300">
                      {pairwiseData.next_pair.candidate_a.label}
                    </p>
                    <pre className="mt-2 whitespace-pre-wrap font-mono text-xs text-slate-200">
                      {pairwiseData.next_pair.candidate_a.output}
                    </pre>
                  </div>
                  <div className="rounded-lg border border-slate-700 bg-slate-950 p-4">
                    <p className="text-xs font-semibold uppercase tracking-wider text-amber-300">
                      {pairwiseData.next_pair.candidate_b.label}
                    </p>
                    <pre className="mt-2 whitespace-pre-wrap font-mono text-xs text-slate-200">
                      {pairwiseData.next_pair.candidate_b.output}
                    </pre>
                  </div>
                </div>

                <input
                  type="text"
                  value={pairRationale}
                  onChange={(e) => setPairRationale(e.target.value)}
                  placeholder="Optional rationale for your vote..."
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
                />
                <div className="flex flex-wrap gap-2">
                  <button
                    type="button"
                    disabled={voting}
                    onClick={() => void handleVote("a")}
                    className="rounded-lg bg-indigo-600 px-4 py-2 text-xs font-semibold text-white hover:bg-indigo-500 disabled:opacity-50"
                  >
                    A is better
                  </button>
                  <button
                    type="button"
                    disabled={voting}
                    onClick={() => void handleVote("b")}
                    className="rounded-lg bg-amber-600 px-4 py-2 text-xs font-semibold text-white hover:bg-amber-500 disabled:opacity-50"
                  >
                    B is better
                  </button>
                  <button
                    type="button"
                    disabled={voting}
                    onClick={() => void handleVote("tie")}
                    className="rounded-lg border border-slate-600 px-4 py-2 text-xs font-semibold text-slate-200 hover:border-slate-400 disabled:opacity-50"
                  >
                    Tie
                  </button>
                  <button
                    type="button"
                    disabled={voting}
                    onClick={() => void handleVote("both_bad")}
                    className="rounded-lg border border-rose-700 px-4 py-2 text-xs font-semibold text-rose-300 hover:bg-rose-950/60 disabled:opacity-50"
                  >
                    Both bad
                  </button>
                </div>
              </div>
            )}
          </div>

          {/* Live Elo Table + Vote History */}
          <div className="grid gap-6 lg:grid-cols-2">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="flex items-center justify-between">
                <h3 className="text-sm font-semibold text-white">Live Elo Rankings</h3>
                <div className="flex gap-1.5 text-xs">
                  {(["agent", "model", "run"] as const).map((g) => (
                    <button
                      key={g}
                      type="button"
                      onClick={() => setEloGroupBy(g)}
                      className={`rounded px-2 py-0.5 ${
                        eloGroupBy === g ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
                      }`}
                    >
                      {g}
                    </button>
                  ))}
                </div>
              </div>
              <table className="mt-3 w-full text-left text-xs">
                <thead className="border-b border-slate-800 text-slate-400">
                  <tr>
                    <th className="py-2">#</th>
                    <th className="py-2">Player</th>
                    <th className="py-2">Rating</th>
                    <th className="py-2">W / L / T / BB</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/70">
                  {(pairwiseData?.elo ?? []).map((r, i) => (
                    <tr key={r.player}>
                      <td className="py-2 text-slate-400">{i + 1}</td>
                      <td className="py-2 font-mono text-white">{r.player}</td>
                      <td className="py-2 font-semibold text-amber-300">{r.rating.toFixed(1)}</td>
                      <td className="py-2 font-mono text-slate-300">
                        {r.wins} / {r.losses} / {r.ties} / {r.both_bad}
                      </td>
                    </tr>
                  ))}
                  {(pairwiseData?.elo ?? []).length === 0 && (
                    <tr>
                      <td colSpan={4} className="py-4 text-center text-slate-500">
                        No pairwise votes yet.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>

            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h3 className="text-sm font-semibold text-white">Recent Pairwise Votes ({pairwiseData?.votes.length ?? 0})</h3>
              <ul className="mt-3 max-h-72 space-y-2 overflow-y-auto text-xs">
                {(pairwiseData?.votes ?? []).map((v) => (
                  <li key={v.id} className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-semibold text-indigo-300">winner: {v.winner}</span>
                      <span className="text-slate-500">{v.created_by}</span>
                    </div>
                    <div className="mt-1 flex flex-wrap items-center gap-2 font-mono text-[11px]">
                      <button
                        type="button"
                        onClick={() => onNavigate(runPath(v.run_a))}
                        className="text-indigo-300 hover:underline"
                      >
                        A: {v.run_a.slice(-8)}
                      </button>
                      <span className="text-slate-500">vs</span>
                      <button
                        type="button"
                        onClick={() => onNavigate(runPath(v.run_b))}
                        className="text-amber-300 hover:underline"
                      >
                        B: {v.run_b.slice(-8)}
                      </button>
                    </div>
                    {v.rationale && <p className="mt-1 text-slate-400">{v.rationale}</p>}
                  </li>
                ))}
              </ul>
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
