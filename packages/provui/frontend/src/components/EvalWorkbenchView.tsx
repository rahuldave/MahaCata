import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  ApiError,
  cancelExecution,
  createEvalAssessment,
  createEvalPairwise,
  deleteEvalAssessment,
  deleteFilterPreset,
  enqueueEvalJudge,
  enqueueEvalMlflowBatch,
  enqueueEvalSweep,
  fetchAgentManifests,
  fetchEvalAssessments,
  fetchEvalConfig,
  fetchEvalLeaderboard,
  fetchEvalPairwise,
  fetchEvalRuns,
  fetchExperiments,
  fetchJudgeProgression,
  fetchModels,
  fetchSavedFilters,
  lintEvalSweep,
  saveEvalConfig,
  saveFilterPreset,
  streamSse,
} from "../api";
import type {
  AgentManifestSummary,
  EvalAssessment,
  EvalAssessmentsResponse,
  EvalConfigResponse,
  EvalFilters,
  EvalLeaderboardResponse,
  EvalPairwiseResponse,
  EvalRunsResponse,
  EvalSweepDag,
  ExperimentSummary,
  ExecutionRecord,
  JudgeProgressionRow,
  LintResultResponse,
  LiveFeedItem,
  ModelSummaryItem,
  SavedFilterRecord,
} from "../types";
import { appUriToPath, evalWorkbenchPath, expUriToPath, runPath } from "../urlState";
import { HelpTip } from "./HelpTip";
import { RunDetailStepper } from "./RunDetailStepper";
import { ScopedAssetsPanel } from "./ScopedAssetsPanel";
import { WorkflowDagDiagram } from "./WorkflowDagDiagram";

type EvalTab = "info" | "config" | "runs" | "jobs" | "judges" | "arena" | "prompts" | "skills" | "answers";
type JudgeMode = "contains" | "regex" | "llm" | "reference" | "agentic" | "elo";

interface EvalWorkbenchViewProps {
  initialTab: string;
  initialAssetSubpath?: string;
  initialExperiment: string;
  initialRunId: string | null;
  initialFilters: EvalFilters;
  defaultOrg: string;
  defaultActor: string;
  mlflowConfigured: boolean;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const VALID_TABS: readonly { id: EvalTab; label: string }[] = [
  { id: "info", label: "Info & Matrices" },
  { id: "config", label: "Config" },
  { id: "runs", label: "Runs & Stepper" },
  { id: "jobs", label: "Sweeps & Jobs" },
  { id: "judges", label: "Judges & Agreement" },
  { id: "arena", label: "Pairwise Arena" },
  { id: "prompts", label: "Prompts" },
  { id: "skills", label: "Skills" },
  { id: "answers", label: "Answers" },
];

function normalizeTab(raw: string): EvalTab {
  if (raw === "leaderboard" || raw === "info") return "info";
  if (raw === "config") return "config";
  if (raw === "runs") return "runs";
  if (raw === "sweeps" || raw === "jobs") return "jobs";
  if (raw === "assessments" || raw === "judges") return "judges";
  if (raw === "pairwise" || raw === "arena") return "arena";
  if (raw === "prompts") return "prompts";
  if (raw === "skills") return "skills";
  if (raw === "answers") return "answers";
  return "info";
}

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

function childRunSlug(text: string): string {
  const cleaned = text
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "-")
    .replace(/^[-_]+|[-_]+$/g, "");
  return cleaned || "step";
}

function runMatchesQuestionId(runId: string, questionKey: string, questionId: string): boolean {
  if (questionKey === questionId) return true;
  const parts = runId.split(".");
  if (parts.length === 3 && parts[0] && parts[1] && parts[2]) {
    const slug = childRunSlug(questionId);
    const budget = 128 - parts[0].length - 2;
    const maxN = Math.min(55, Math.max(1, budget - parts[1].length - 9));
    const expected = slug.slice(0, maxN).replace(/[-_]+$/g, "") || "n";
    if (questionKey === expected) return true;
  }
  return false;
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
  initialAssetSubpath = "",
  initialExperiment,
  initialRunId,
  initialFilters,
  defaultOrg,
  defaultActor,
  mlflowConfigured,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: EvalWorkbenchViewProps) {
  const [activeTab, setActiveTab] = useState<EvalTab>(() => normalizeTab(initialTab));
  const [experiments, setExperiments] = useState<ExperimentSummary[]>([]);
  const [selectedExp, setSelectedExp] = useState<string>(initialExperiment);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(initialRunId);
  const [filters, setFilters] = useState<EvalFilters>(initialFilters);
  const [groupBy, setGroupBy] = useState<"agent" | "model">("agent");
  const [eloGroupBy, setEloGroupBy] = useState<"agent" | "model" | "run">("agent");

  const [leaderboard, setLeaderboard] = useState<EvalLeaderboardResponse | null>(null);
  const [runsData, setRunsData] = useState<EvalRunsResponse | null>(null);
  const [assessmentsData, setAssessmentsData] = useState<EvalAssessmentsResponse | null>(null);
  const [pairwiseData, setPairwiseData] = useState<EvalPairwiseResponse | null>(null);
  const [lintResult, setLintResult] = useState<LintResultResponse | null>(null);
  const [lastLintedYaml, setLastLintedYaml] = useState<string | null>(null);
  const [infoDag, setInfoDag] = useState<EvalSweepDag | null>(null);
  const [infoDagSource, setInfoDagSource] = useState<"questions" | "runs">("questions");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Sweep launcher state
  const [sweepYaml, setSweepYaml] = useState<string>(() => defaultSweepYaml(defaultOrg, initialExperiment));
  const [skipExisting, setSkipExisting] = useState<boolean>(true);
  const [sweepRuntime, setSweepRuntime] = useState<string>("");
  const [sweepSurface, setSweepSurface] = useState<string>("");
  const [sweepProfilePin, setSweepProfilePin] = useState<string>("");
  const [sweepSessionId, setSweepSessionId] = useState<string>("");
  const [sweepExternalFacing, setSweepExternalFacing] = useState<boolean>(false);
  const [activeJob, setActiveJob] = useState<ExecutionRecord | null>(null);
  const [jobEvents, setJobEvents] = useState<LiveFeedItem[]>([]);
  const [jobRunning, setJobRunning] = useState(false);
  const sseAbortRef = useRef<AbortController | null>(null);
  const loadSeqRef = useRef(0);
  const lintSeqRef = useRef(0);

  // Inline human assessment state
  const [gradeRunId, setGradeRunId] = useState<string>("");
  const [gradeMetric, setGradeMetric] = useState<string>("accuracy");
  const [gradeValue, setGradeValue] = useState<string>("0.9");
  const [gradeRationale, setGradeRationale] = useState<string>("");
  const [submittingGrade, setSubmittingGrade] = useState(false);

  // Judge launcher state
  const [judgeMetric, setJudgeMetric] = useState<string>("contains_45m");
  const [judgeMode, setJudgeMode] = useState<JudgeMode>("contains");
  const [judgeContains, setJudgeContains] = useState<string>("45M");
  const [judgeRegex, setJudgeRegex] = useState<string>("\\$45M|45 million");
  const [judgeModel, setJudgeModel] = useState<string>("openai/gpt-4o-mini");
  const [judgeRefUri, setJudgeRefUri] = useState<string>("");
  const [judgeRefText, setJudgeRefText] = useState<string>("");
  const [judgeTools, setJudgeTools] = useState<string>("");
  const [judgeRubric, setJudgeRubric] = useState<string>("Verify restated Q4 revenue figure appears accurately.");
  const [judgeRuntime, setJudgeRuntime] = useState<string>("");
  const [judgeSurface, setJudgeSurface] = useState<string>("");
  const [judgeProfilePin, setJudgeProfilePin] = useState<string>("");
  const [judgeSessionId, setJudgeSessionId] = useState<string>("");
  const [judgeExternalFacing, setJudgeExternalFacing] = useState<boolean>(false);
  const [progressionRows, setProgressionRows] = useState<JudgeProgressionRow[]>([]);

  // Config editor state (Phase 5C-2)
  const [configData, setConfigData] = useState<EvalConfigResponse | null>(null);
  const [configMode, setConfigMode] = useState<"structured" | "yaml">("structured");
  const [configSubTab, setConfigSubTab] = useState<"experiment" | "sweep">(
    initialAssetSubpath?.toLowerCase() === "sweep" ? "sweep" : "experiment",
  );
  const [registryModels, setRegistryModels] = useState<ModelSummaryItem[]>([]);
  const [registryAgents, setRegistryAgents] = useState<AgentManifestSummary[]>([]);
  const [pickedAgentUri, setPickedAgentUri] = useState("");
  const [pickedModelUri, setPickedModelUri] = useState("");
  const [newSetupName, setNewSetupName] = useState("candidate-1");
  const [newQuestionId, setNewQuestionId] = useState("q1");
  const [newQuestionPrompt, setNewQuestionPrompt] = useState("");
  const [newQuestionDependsOn, setNewQuestionDependsOn] = useState("");
  const [newQuestionInput, setNewQuestionInput] = useState("");
  const [runningCfgSweep, setRunningCfgSweep] = useState(false);
  const [cfgExpYaml, setCfgExpYaml] = useState<string>("");
  const [cfgSweepYaml, setCfgSweepYaml] = useState<string>("");
  const [cfgMessage, setCfgMessage] = useState<string>("update experiment config");
  const [cfgKind, setCfgKind] = useState<string>("agent-eval");
  const [cfgDesc, setCfgDesc] = useState<string>("");
  const [cfgType, setCfgType] = useState<string>("");
  const [cfgMetrics, setCfgMetrics] = useState<string>("");
  const [cfgInputs, setCfgInputs] = useState<string>("");
  const [savingConfig, setSavingConfig] = useState<boolean>(false);

  // Saved filters state (Phase 5C-2)
  const [savedFilters, setSavedFilters] = useState<SavedFilterRecord[]>([]);
  const [newFilterName, setNewFilterName] = useState<string>("");
  const [savingFilter, setSavingFilter] = useState<boolean>(false);

  // Pairwise rationale state
  const [pairRationale, setPairRationale] = useState<string>("");
  const [voting, setVoting] = useState(false);

  useEffect(() => {
    setActiveTab(normalizeTab(initialTab));
  }, [initialTab]);

  useEffect(() => {
    setSelectedExp(initialExperiment);
  }, [initialExperiment]);

  useEffect(() => {
    lintSeqRef.current += 1;
    setInfoDag(null);
    setLintResult(null);
    setLastLintedYaml(null);
  }, [selectedExp]);

  useEffect(() => {
    setSelectedRunId(initialRunId);
  }, [initialRunId]);

  useEffect(() => {
    setFilters(initialFilters);
  }, [initialFilters]);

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
    const seq = ++loadSeqRef.current;
    setLoading(true);
    setError(null);
    const exp = selectedExp || undefined;
    try {
      if (activeTab === "info") {
        const [lb, rn, cfg] = await Promise.all([
          fetchEvalLeaderboard({ experiment: exp, group_by: groupBy }),
          fetchEvalRuns({ experiment: exp }),
          exp ? fetchEvalConfig(exp).catch(() => null) : Promise.resolve(null),
        ]);
        if (seq !== loadSeqRef.current) return;
        setLeaderboard(lb);
        setRunsData(rn);
        setInfoDag(cfg?.dag ?? null);
      } else if (activeTab === "config") {
        if (!exp) {
          setConfigData(null);
          return;
        }
        const [cfg, modsRes, agsRes] = await Promise.all([
          fetchEvalConfig(exp),
          fetchModels().catch(() => ({ models: [] as ModelSummaryItem[], roots: [], truncated: false, grant_id: "" })),
          fetchAgentManifests().catch(() => ({
            agents: [] as AgentManifestSummary[],
            roots: [],
            truncated: false,
            grant_id: "",
          })),
        ]);
        if (seq !== loadSeqRef.current) return;
        setConfigData(cfg);
        setRegistryModels(modsRes.models);
        setRegistryAgents(agsRes.agents);
        setCfgExpYaml(cfg.experiment_yaml);
        setCfgSweepYaml(cfg.sweep_yaml);
        const doc = cfg.experiment_doc ?? {};
        setCfgKind(typeof doc.kind === "string" ? doc.kind : "agent-eval");
        setCfgDesc(typeof doc.description === "string" ? doc.description : "");
        setCfgType(typeof doc.type === "string" ? doc.type : "");
        setCfgMetrics(Array.isArray(doc.metrics) ? doc.metrics.map(String).join(", ") : "");
        setCfgInputs(Array.isArray(doc.inputs) ? doc.inputs.map(String).join("\n") : "");
      } else if (activeTab === "runs") {
        let effectiveFilters: EvalFilters = filters;
        let loadedSaved: SavedFilterRecord[] = [];
        if (exp) {
          const sf = await fetchSavedFilters(exp).catch(() => null);
          if (seq !== loadSeqRef.current) return;
          loadedSaved = sf?.saved_filters ?? [];
          if (filters.saved_filter) {
            const preset = loadedSaved.find((f) => f.name === filters.saved_filter);
            if (preset) {
              effectiveFilters = { ...preset.filters, ...filters };
              const needsSync = Object.keys(preset.filters).some((k) => {
                const key = k as keyof EvalFilters;
                return effectiveFilters[key] !== filters[key];
              });
              if (needsSync) {
                setFilters(effectiveFilters);
              }
            }
          }
        }
        const rn = await fetchEvalRuns({ experiment: exp, ...effectiveFilters });
        if (seq !== loadSeqRef.current) return;
        setRunsData(rn);
        setSavedFilters(loadedSaved);
      } else if (activeTab === "judges") {
        const [res, prog] = await Promise.all([
          fetchEvalAssessments({ experiment: exp, include_runs: true }),
          fetchJudgeProgression(exp).catch(() => ({ progression: [] as JudgeProgressionRow[], grant_id: "" })),
        ]);
        if (seq !== loadSeqRef.current) return;
        setAssessmentsData(res);
        setProgressionRows(prog.progression);
        setGradeRunId((prev) =>
          res.runs.some((r) => r.run_id === prev) ? prev : (res.runs[0]?.run_id ?? ""),
        );
      } else if (activeTab === "arena") {
        const res = await fetchEvalPairwise({ experiment: exp, group_by: eloGroupBy });
        if (seq !== loadSeqRef.current) return;
        setPairwiseData(res);
      }
    } catch (err) {
      if (seq !== loadSeqRef.current) return;
      handleApiError(err);
    } finally {
      if (seq === loadSeqRef.current) {
        setLoading(false);
      }
    }
  }, [activeTab, selectedExp, filters, groupBy, eloGroupBy, handleApiError]);

  useEffect(() => {
    if (activeTab !== "jobs" && activeTab !== "prompts" && activeTab !== "skills" && activeTab !== "answers") {
      void loadTabData();
    }
  }, [activeTab, loadTabData]);

  // ArrowDown on the Runs list opens the first filtered run in the Run Detail Stepper.
  useEffect(() => {
    if (activeTab !== "runs" || selectedRunId) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "ArrowDown" || e.metaKey || e.ctrlKey || e.altKey) return;
      const t = e.target;
      if (t instanceof HTMLElement) {
        const tag = t.tagName.toLowerCase();
        if (tag === "input" || tag === "textarea" || tag === "select" || t.isContentEditable) return;
      }
      const first = runsData?.runs[0];
      if (first) {
        e.preventDefault();
        setSelectedRunId(first.run_id);
        onNavigate(evalWorkbenchPath(selectedExp, "runs", filters, first.run_id));
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [activeTab, selectedRunId, runsData?.runs, selectedExp, filters, onNavigate]);

  const followJobStream = useCallback(
    (job: ExecutionRecord, onFinished?: () => void) => {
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
        `/api/v1/executions/${encodeURIComponent(job.execution_id)}/events`,
        {
          onItem: (item) => {
            setJobEvents((prev) => [...prev, item]);
            if (item.type === "done") {
              const finalStatus = (item.status as ExecutionRecord["status"]) ?? "completed";
              setActiveJob((prev) => (prev ? { ...prev, status: finalStatus } : prev));
              if (finalStatus === "failed") {
                setError(`Execution ${job.execution_id} finished with status: ${finalStatus}`);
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
    setSelectedRunId(null);
    setNotice(null);
    onNavigate(evalWorkbenchPath(selectedExp, tab, tab === "runs" ? filters : undefined, null));
  };

  useEffect(() => {
    setConfigSubTab(initialAssetSubpath?.toLowerCase() === "sweep" ? "sweep" : "experiment");
  }, [initialAssetSubpath]);

  const switchConfigSubTab = (sub: "experiment" | "sweep") => {
    setConfigSubTab(sub);
    if (selectedExp) {
      onNavigate(evalWorkbenchPath(selectedExp, "config", undefined, null, sub));
    }
  };

  const appendRegistrySetupToSweep = () => {
    const name = newSetupName.trim() || "candidate";
    const lines: string[] = [`  - name: ${JSON.stringify(name)}`];
    if (pickedAgentUri) {
      lines.push(`    agent: ${JSON.stringify(pickedAgentUri)}`);
    } else {
      lines.push(`    backend: "litellm"`);
    }
    if (pickedModelUri) {
      lines.push(`    model: ${JSON.stringify(pickedModelUri)}`);
    } else if (!pickedAgentUri) {
      lines.push(`    model: "openai/gpt-4o-mini"`);
    }
    const block = lines.join("\n");
    if (!cfgSweepYaml.trim()) {
      setCfgSweepYaml(
        `run:\n  org: ${JSON.stringify(defaultOrg)}\n  domain: "eval"\n  env: "dev"\n  actor: ${JSON.stringify(defaultActor)}\nexperiment: ${JSON.stringify(selectedExp)}\nsetups:\n${block}\nquestions:\n  - id: "q1"\n    prompt: "Summarize the staged filing."\n`,
      );
      return;
    }
    if (/^setups:\s*(\[\s*\])?\s*$/m.test(cfgSweepYaml)) {
      setCfgSweepYaml(cfgSweepYaml.replace(/^setups:\s*(\[\s*\])?\s*$/m, `setups:\n${block}`));
    } else {
      setCfgSweepYaml(`${cfgSweepYaml.trimEnd()}\nsetups:\n${block}\n`);
    }
  };

  const appendQuestionToSweep = () => {
    const qid = newQuestionId.trim() || "q1";
    const qPrompt = newQuestionPrompt.trim() || "Answer the evaluation prompt.";
    const deps = newQuestionDependsOn
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const lines: string[] = [`  - id: ${JSON.stringify(qid)}`, `    prompt: ${JSON.stringify(qPrompt)}`];
    if (deps.length > 0) {
      lines.push(`    depends_on: [${deps.map((d) => JSON.stringify(d)).join(", ")}]`);
    }
    if (newQuestionInput.trim()) {
      lines.push(`    inputs: [${JSON.stringify(newQuestionInput.trim())}]`);
    }
    const block = lines.join("\n");
    if (!cfgSweepYaml.trim()) {
      setCfgSweepYaml(
        `run:\n  org: ${JSON.stringify(defaultOrg)}\n  domain: "eval"\n  env: "dev"\n  actor: ${JSON.stringify(defaultActor)}\nexperiment: ${JSON.stringify(selectedExp)}\nsetups:\n  - name: "candidate-1"\n    backend: "litellm"\n    model: "openai/gpt-4o-mini"\nquestions:\n${block}\n`,
      );
      setNewQuestionPrompt("");
      return;
    }
    if (/^questions:\s*(\[\s*\])?\s*(#.*)?$/m.test(cfgSweepYaml)) {
      setCfgSweepYaml(cfgSweepYaml.replace(/^questions:\s*(\[\s*\])?\s*(#.*)?$/m, `questions:\n${block}`));
    } else {
      setCfgSweepYaml(`${cfgSweepYaml.trimEnd()}\nquestions:\n${block}\n`);
    }
    setNewQuestionPrompt("");
  };

  const handleRunConfigSweep = async () => {
    if (!cfgSweepYaml.trim()) return;
    setRunningCfgSweep(true);
    setError(null);
    setNotice(null);
    try {
      const res = await enqueueEvalSweep({ sweep_yaml: cfgSweepYaml });
      switchTab("jobs");
      setNotice(`Enqueued sweep execution ${res.execution.execution_id}.`);
      followJobStream(res.execution);
    } catch (err) {
      handleApiError(err);
    } finally {
      setRunningCfgSweep(false);
    }
  };

  const updateFilter = (key: keyof EvalFilters, value: string) => {
    const next: EvalFilters = { ...filters };
    if (key !== "saved_filter") {
      delete next.saved_filter;
    }
    if (value) {
      next[key] = value;
    } else {
      delete next[key];
    }
    setFilters(next);
    setSelectedRunId(null);
    onNavigate(evalWorkbenchPath(selectedExp, "runs", next, null));
  };

  const openFilteredRuns = (nextFilters: EvalFilters) => {
    setFilters(nextFilters);
    setActiveTab("runs");
    setSelectedRunId(null);
    onNavigate(evalWorkbenchPath(selectedExp, "runs", nextFilters, null));
  };

  const openStepperRun = (runId: string) => {
    const nextFilters = activeTab === "runs" ? filters : {};
    if (activeTab !== "runs") {
      setFilters(nextFilters);
    }
    setActiveTab("runs");
    setSelectedRunId(runId);
    onNavigate(evalWorkbenchPath(selectedExp, "runs", nextFilters, runId));
  };

  const handleLintSweep = async () => {
    const targetYaml = sweepYaml;
    const seq = ++lintSeqRef.current;
    setError(null);
    setLintResult(null);
    setLastLintedYaml(null);
    try {
      const res = await lintEvalSweep({ sweep_yaml: targetYaml });
      if (lintSeqRef.current !== seq) return;
      setLintResult(res);
      setLastLintedYaml(targetYaml);
    } catch (err) {
      if (lintSeqRef.current !== seq) return;
      handleApiError(err);
    }
  };

  const handleLaunchSweep = async () => {
    setError(null);
    setNotice(null);
    try {
      const res = await enqueueEvalSweep({
        sweep_yaml: sweepYaml,
        skip_existing: skipExisting,
        runtime: sweepRuntime.trim() || undefined,
        surface: sweepSurface.trim() || undefined,
        profile_pin: sweepProfilePin.trim() || undefined,
        session_id: sweepSessionId.trim() || undefined,
        external_facing: sweepExternalFacing || undefined,
      });
      setNotice(`Enqueued sweep execution ${res.execution.execution_id}`);
      followJobStream(res.execution);
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleCancelActiveJob = async () => {
    if (!activeJob) return;
    try {
      const res = await cancelExecution(activeJob.execution_id);
      setActiveJob(res.execution);
      setJobRunning(false);
      setNotice(`Cancelled execution ${res.execution.execution_id}`);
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

  const handleSaveEvalConfig = async () => {
    if (!selectedExp) return;
    setSavingConfig(true);
    setError(null);
    setNotice(null);
    setLintResult(null);
    try {
      let expYamlToSave = cfgExpYaml;
      if (configSubTab === "experiment" && configMode === "structured") {
        const metricsList = cfgMetrics
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean);
        const inputsList = cfgInputs
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean);
        const existingDoc = configData?.experiment_doc ?? {};
        const expParts = selectedExp.replace(/^experiment:\/\//, "").split("?")[0].split("/").filter(Boolean);
        const derivedProj =
          expParts.length === 5 ? `project://${expParts.slice(0, 4).join("/")}` : undefined;
        const resolvedProj =
          typeof existingDoc.project === "string" && existingDoc.project.trim()
            ? existingDoc.project.trim()
            : derivedProj;
        const projLine = resolvedProj ? `project: ${JSON.stringify(resolvedProj)}\n` : "";
        const typeLine = cfgType.trim() ? `type: ${JSON.stringify(cfgType.trim())}\n` : "";
        expYamlToSave =
          `kind: ${JSON.stringify(cfgKind.trim() || "agent-eval")}\n` +
          `description: ${JSON.stringify(cfgDesc.trim())}\n` +
          `inputs:\n${inputsList.length ? inputsList.map((i) => `  - ${JSON.stringify(i)}`).join("\n") : "  []"}\n` +
          `metrics:\n${metricsList.length ? metricsList.map((m) => `  - ${JSON.stringify(m)}`).join("\n") : "  []"}\n` +
          projLine +
          typeLine;
        setCfgExpYaml(expYamlToSave);
      }
      const res = await saveEvalConfig({
        experiment: selectedExp,
        experiment_yaml: configSubTab === "experiment" && expYamlToSave.trim() ? expYamlToSave : undefined,
        sweep_yaml: configSubTab === "sweep" && cfgSweepYaml.trim() ? cfgSweepYaml : undefined,
        message: cfgMessage.trim() || `update ${configSubTab} config`,
      });
      if (res.lint) setLintResult(res.lint);
      setNotice(`Committed config -> ${res.pinned}`);
      await loadTabData();
    } catch (err) {
      handleApiError(err);
    } finally {
      setSavingConfig(false);
    }
  };

  const handleSaveFilterPreset = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedExp || !newFilterName.trim()) return;
    setSavingFilter(true);
    setError(null);
    setNotice(null);
    try {
      const cleanFilters: EvalFilters = { ...filters };
      delete cleanFilters.saved_filter;
      const res = await saveFilterPreset({
        experiment: selectedExp,
        name: newFilterName.trim(),
        filters: cleanFilters,
      });
      setNewFilterName("");
      setNotice(`Saved filter preset "${res.saved_filter.name}" (${res.pinned}).`);
      const next = { ...cleanFilters, saved_filter: res.saved_filter.name };
      openFilteredRuns(next);
    } catch (err) {
      handleApiError(err);
    } finally {
      setSavingFilter(false);
    }
  };

  const handleDeleteFilterPreset = async (name: string) => {
    if (!selectedExp) return;
    setError(null);
    try {
      await deleteFilterPreset(selectedExp, name);
      setNotice(`Deleted saved filter "${name}".`);
      setSavedFilters((prev) => prev.filter((f) => f.name !== name));
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleLaunchJudge = async () => {
    setError(null);
    setNotice(null);
    const runIds = selectedExp ? undefined : (assessmentsData?.runs ?? []).slice(0, 10).map((r) => r.run_id);
    const toolsList = judgeTools
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const usesModel =
      judgeMode === "llm" ||
      judgeMode === "agentic" ||
      ((judgeMode === "reference" || judgeMode === "elo") && judgeModel.trim().length > 0);
    try {
      const res = await enqueueEvalJudge({
        experiment: selectedExp || undefined,
        run_ids: runIds,
        metric_name: judgeMetric.trim(),
        rubric: judgeRubric.trim(),
        mode: judgeMode,
        contains: judgeMode === "contains" ? judgeContains : undefined,
        regex: judgeMode === "regex" ? judgeRegex : undefined,
        model: usesModel ? judgeModel.trim() : undefined,
        reference_uri: judgeMode === "reference" && judgeRefUri.trim() ? judgeRefUri.trim() : undefined,
        reference_text:
          judgeMode === "reference" && !judgeRefUri.trim() && judgeRefText.trim() ? judgeRefText.trim() : undefined,
        tools: judgeMode === "agentic" ? toolsList : undefined,
        runtime: judgeRuntime.trim() || undefined,
        surface: judgeSurface.trim() || undefined,
        profile_pin: judgeProfilePin.trim() || undefined,
        session_id: judgeSessionId.trim() || undefined,
        external_facing: judgeExternalFacing || undefined,
      });
      setNotice(`Enqueued judge execution ${res.execution.execution_id}`);
      followJobStream(res.execution, () => void loadTabData());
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
      setNotice(`Enqueued MLflow batch copy execution ${res.execution.execution_id}`);
      followJobStream(res.execution);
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

  const questionRunCounts = useMemo(() => {
    const counts: Record<string, number> = {};
    const runs = runsData?.runs ?? [];
    for (const r of runs) {
      if (r.question_key) {
        counts[r.question_key] = (counts[r.question_key] ?? 0) + 1;
      }
    }
    for (const node of infoDag?.nodes ?? []) {
      let matched = 0;
      for (const r of runs) {
        if (runMatchesQuestionId(r.run_id, r.question_key, node.id)) {
          matched += 1;
        }
      }
      counts[node.id] = matched;
    }
    return counts;
  }, [runsData?.runs, infoDag?.nodes]);

  const runNodeLabels = useMemo(() => {
    const labels: Record<string, string> = {};
    for (const r of runsData?.runs ?? []) {
      labels[r.run_id] = r.question_key ? `${r.question_key} (${r.run_id.slice(-6)})` : r.run_id.slice(-12);
    }
    return labels;
  }, [runsData?.runs]);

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
      const parentRunId = a.target_kind === "run" ? a.target_id : a.run_id;
      if (!parentRunId) continue;
      const list = map.get(parentRunId) ?? [];
      list.push(a);
      map.set(parentRunId, list);
    }
    return map;
  }, [assessmentsData?.assessments]);

  return (
    <section className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Evaluation Workbench</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Evaluations, Sweeps &amp; Blind Arena
            <HelpTip
              title="Evaluation Workbench"
              body="Inspect experiment leaderboards, DAG sweeps, LLM/code/reference judge runs and Cohen's kappa agreement, blind Pairwise Arena votes, and experiment-scoped prompts, skills, and answers."
              uri="experiment://org/domain/env/project/exp_name"
              docPath="provui.html"
            />
          </h1>
          <p className="mt-1 text-sm text-slate-400">
            Compare model cost, cache savings, composite scores, human/judge agreement and Elo ratings over immutable
            runs.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {selectedExp && (
            <button
              type="button"
              onClick={() => onNavigate(expUriToPath(selectedExp))}
              className="rounded-lg border border-indigo-700/80 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900"
            >
              Version Diff &amp; Compare &rarr;
            </button>
          )}
          <label className="flex items-center gap-2 text-xs text-slate-400">
            <span>Experiment</span>
            <select
              aria-label="Filter by Experiment"
              value={selectedExp}
              onChange={(e) => {
                const nextExp = e.target.value;
                setSelectedExp(nextExp);
                setSelectedRunId(null);
                onNavigate(evalWorkbenchPath(nextExp, activeTab, activeTab === "runs" ? filters : undefined, null));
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
              <span className="font-mono text-[11px] text-slate-400">{activeJob.execution_id}</span>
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

      {/* TAB 1: Info, Leaderboard & Matrices */}
      {activeTab === "info" && (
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

          {/* Phase 5C-1 + Slice 2: Interactive SVG/Mermaid Workflow DAG & Setup x Setup Pairwise Win Matrix */}
          <div className="grid gap-4 lg:grid-cols-2">
            <div className="space-y-2">
              {infoDag && infoDag.nodes.length > 0 && (runsData?.dag_edges.length ?? 0) > 0 && (
                <div className="flex items-center justify-end gap-1.5 text-[11px]">
                  <span className="text-slate-400">DAG view:</span>
                  <div className="inline-flex rounded-lg border border-slate-700 bg-slate-950 p-0.5">
                    <button
                      type="button"
                      onClick={() => setInfoDagSource("questions")}
                      className={`rounded-md px-2 py-0.5 font-medium ${
                        infoDagSource === "questions" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                      }`}
                    >
                      Question DAG
                    </button>
                    <button
                      type="button"
                      onClick={() => setInfoDagSource("runs")}
                      className={`rounded-md px-2 py-0.5 font-medium ${
                        infoDagSource === "runs" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                      }`}
                    >
                      Run Edges ({runsData?.dag_edges.length ?? 0})
                    </button>
                  </div>
                </div>
              )}
              {infoDag && infoDag.nodes.length > 0 && (infoDagSource === "questions" || (runsData?.dag_edges.length ?? 0) === 0) ? (
                <WorkflowDagDiagram
                  serverDag={infoDag}
                  nodeRunCounts={questionRunCounts}
                  title="Question Workflow DAG"
                  subtitle="Configured sweep.yaml dependencies (click a node to filter runs)"
                  onSelectNode={(qid) => openFilteredRuns({ question: qid })}
                  compact
                />
              ) : (
                <WorkflowDagDiagram
                  fallbackEdges={runsData?.dag_edges ?? []}
                  nodeLabels={runNodeLabels}
                  title="Question & Run DAG Dependencies"
                  subtitle="Recorded depends_on run edges (click a node to open in stepper)"
                  emptyMessage="No sweep.yaml or depends_on DAG edges recorded in this scope yet."
                  onSelectNode={(rid) => openStepperRun(rid)}
                  compact
                />
              )}
            </div>

            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-2">
              <h3 className="text-sm font-semibold text-white">
                Pairwise Win Matrix (Click to Filter Runs)
                <HelpTip
                  title="Pairwise Win Matrix"
                  body="Head-to-head win rates from blind human Arena votes and automated EloJudge runs. Click any cell to filter the runs table."
                  docPath="provui.html"
                />
              </h3>
              {Object.keys(runsData?.win_matrix ?? {}).length === 0 ? (
                <p className="text-xs text-slate-500">No pairwise votes recorded yet.</p>
              ) : (
                <div className="overflow-x-auto">
                  <table className="min-w-full text-left text-xs">
                    <thead className="text-slate-400">
                      <tr>
                        <th className="px-2 py-1">Setup</th>
                        {Object.keys(runsData?.win_matrix ?? {}).map((col) => (
                          <th key={col} className="px-2 py-1 font-mono">
                            {col}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800">
                      {Object.keys(runsData?.win_matrix ?? {}).map((rowSetup) => (
                        <tr key={rowSetup}>
                          <td className="px-2 py-1.5 font-mono text-white">{rowSetup}</td>
                          {Object.keys(runsData?.win_matrix ?? {}).map((colSetup) => {
                            if (rowSetup === colSetup) {
                              return (
                                <td key={colSetup} className="px-2 py-1.5 text-slate-600">
                                  —
                                </td>
                              );
                            }
                            const cell = runsData?.win_matrix[rowSetup]?.[colSetup];
                            if (!cell) {
                              return (
                                <td key={colSetup} className="px-2 py-1.5 text-slate-600">
                                  0-0
                                </td>
                              );
                            }
                            return (
                              <td key={colSetup} className="px-2 py-1.5">
                                <button
                                  type="button"
                                  onClick={() => openFilteredRuns({ setup: rowSetup, elo_status: "voted" })}
                                  className="rounded border border-slate-700 bg-slate-950 px-1.5 py-0.5 font-mono text-[11px] text-emerald-300 hover:border-indigo-400"
                                >
                                  {cell.wins}W-{cell.losses}L{cell.ties ? `-${cell.ties}T` : ""}
                                </button>
                              </td>
                            );
                          })}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          </div>

          {/* Model x Setup Quick Filter Cards */}
          {(leaderboard?.rows.length ?? 0) > 0 && (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-4 space-y-2">
              <h3 className="text-sm font-semibold text-white">
                Model &times; Setup Filter Matrix
                <HelpTip
                  title="Model x Setup Matrix"
                  body="Cross-tabulates runs by model and agent setup with average composite score and spend. Click any cell to slice runs."
                  docPath="provui.html"
                />
              </h3>
              <div className="flex flex-wrap gap-2">
                {filteredRows.map((row, i) => {
                  const setupShort = (row.agent_id ?? "").split("/").pop() ?? "";
                  return (
                    <button
                      key={`${row.agent_id}-${row.model}-${i}`}
                      type="button"
                      onClick={() =>
                        openFilteredRuns({
                          ...(setupShort ? { setup: setupShort } : {}),
                          ...(row.model ? { model: row.model } : {}),
                        })
                      }
                      className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-left text-xs hover:border-indigo-400"
                    >
                      <span className="font-mono text-white">{setupShort || row.agent_id}</span>{" "}
                      <span className="text-slate-400">&middot; {row.model}</span>{" "}
                      <span className="font-semibold text-indigo-300">
                        {row.composite_score !== null ? `${(row.composite_score * 100).toFixed(1)}%` : `${row.runs} runs`}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>
          )}
        </div>
      )}

      {/* TAB 1B: Split Experiment Config (/config/experiment) & provrun Sweep (/config/sweep) */}
      {activeTab === "config" && (
        <div className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
          {!selectedExp ? (
            <p className="text-slate-400">Select an experiment above to inspect or edit its configuration.</p>
          ) : (
            <>
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-3">
                <div className="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    onClick={() => switchConfigSubTab("experiment")}
                    className={`rounded-lg px-3 py-1.5 font-medium ${
                      configSubTab === "experiment"
                        ? "bg-indigo-600 text-white"
                        : "border border-slate-700 text-slate-300 hover:border-slate-500"
                    }`}
                  >
                    Experiment (experiment.yaml)
                  </button>
                  <button
                    type="button"
                    onClick={() => switchConfigSubTab("sweep")}
                    className={`rounded-lg px-3 py-1.5 font-medium ${
                      configSubTab === "sweep"
                        ? "bg-indigo-600 text-white"
                        : "border border-slate-700 text-slate-300 hover:border-slate-500"
                    }`}
                  >
                    Sweep (provrun sweep.yaml)
                  </button>
                </div>
                <div className="flex flex-wrap items-center gap-1.5">
                  <span className="text-[11px] text-slate-500">Jump to:</span>
                  {(["judges", "prompts", "skills", "answers"] as const).map((target) => (
                    <button
                      key={target}
                      type="button"
                      onClick={() => switchTab(target)}
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1 capitalize text-slate-300 hover:border-indigo-500 hover:text-white"
                    >
                      {target}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h2 className="text-sm font-semibold text-white">
                    {configSubTab === "experiment" ? "Experiment Metadata (experiment.yaml)" : "provrun Sweep & Question DAG (sweep.yaml)"}
                  </h2>
                  <p className="mt-0.5 font-mono text-[11px] text-slate-400">
                    {configData?.pinned || selectedExp}
                  </p>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  {configSubTab === "experiment" && (
                    <>
                      <button
                        type="button"
                        onClick={() => setConfigMode("structured")}
                        className={`rounded-lg px-2.5 py-1 font-medium ${
                          configMode === "structured"
                            ? "bg-indigo-600 text-white"
                            : "border border-slate-700 text-slate-300"
                        }`}
                      >
                        Structured
                      </button>
                      <button
                        type="button"
                        onClick={() => setConfigMode("yaml")}
                        className={`rounded-lg px-2.5 py-1 font-medium ${
                          configMode === "yaml" ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
                        }`}
                      >
                        Raw YAML
                      </button>
                    </>
                  )}
                  <button
                    type="button"
                    onClick={() => void loadTabData()}
                    className="rounded-lg border border-slate-700 px-2.5 py-1 text-slate-300 hover:border-slate-500"
                  >
                    Reload
                  </button>
                  {configSubTab === "sweep" && (
                    <>
                      <button
                        type="button"
                        onClick={() => {
                          const targetYaml = cfgSweepYaml;
                          if (!targetYaml.trim()) return;
                          void lintEvalSweep({ sweep_yaml: targetYaml })
                            .then((res) => {
                              setLintResult(res);
                              setLastLintedYaml(targetYaml);
                            })
                            .catch(handleApiError);
                        }}
                        className="rounded-lg border border-indigo-700 px-2.5 py-1 text-indigo-200 hover:bg-indigo-950"
                      >
                        Lint Sweep
                      </button>
                      <button
                        type="button"
                        disabled={runningCfgSweep || !cfgSweepYaml.trim()}
                        onClick={() => void handleRunConfigSweep()}
                        className="rounded-lg bg-indigo-600 px-3 py-1 font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                      >
                        {runningCfgSweep ? "Starting..." : "Run Sweep"}
                      </button>
                    </>
                  )}
                </div>
              </div>

              {lintResult && (
                <div
                  className={`rounded-lg border px-3 py-2 ${
                    lintResult.ok
                      ? "border-emerald-800 bg-emerald-950/50 text-emerald-200"
                      : "border-rose-800 bg-rose-950/50 text-rose-200"
                  }`}
                >
                  {lintResult.ok ? "Lint passed." : `Lint found ${lintResult.issues.length} issue(s):`}
                  {lintResult.issues.map((iss, i) => (
                    <div key={i} className="mt-1 font-mono text-[11px]">
                      [{iss.severity}] {iss.path}: {iss.message}
                    </div>
                  ))}
                </div>
              )}

              {configSubTab === "experiment" ? (
                configMode === "structured" ? (
                  <div className="grid gap-3 sm:grid-cols-2">
                    <label className="space-y-1">
                      <span className="text-slate-400">Kind</span>
                      <input
                        value={cfgKind}
                        onChange={(e) => setCfgKind(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                      />
                    </label>
                    <label className="space-y-1">
                      <span className="text-slate-400">Compatibility Type</span>
                      <input
                        value={cfgType}
                        onChange={(e) => setCfgType(e.target.value)}
                        placeholder="e.g. qa, extraction"
                        className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                      />
                    </label>
                    <label className="space-y-1 sm:col-span-2">
                      <span className="text-slate-400">Description</span>
                      <input
                        value={cfgDesc}
                        onChange={(e) => setCfgDesc(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
                      />
                    </label>
                    <label className="space-y-1">
                      <span className="text-slate-400">Metrics (comma-separated)</span>
                      <input
                        value={cfgMetrics}
                        onChange={(e) => setCfgMetrics(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                      />
                    </label>
                    <label className="space-y-1">
                      <span className="text-slate-400">Input URIs (one per line)</span>
                      <textarea
                        rows={3}
                        value={cfgInputs}
                        onChange={(e) => setCfgInputs(e.target.value)}
                        className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                      />
                    </label>
                  </div>
                ) : (
                  <label className="block space-y-1">
                    <span className="font-mono text-slate-400">experiment.yaml</span>
                    <textarea
                      rows={14}
                      value={cfgExpYaml}
                      onChange={(e) => setCfgExpYaml(e.target.value)}
                      className="w-full rounded border border-slate-700 bg-slate-950 p-3 font-mono text-slate-100"
                    />
                  </label>
                )
              ) : (
                <div className="space-y-4">
                  <div className="grid gap-3 rounded-lg border border-slate-800 bg-slate-950/70 p-3 lg:grid-cols-2">
                    <div className="space-y-2">
                      <p className="font-semibold text-slate-200">Add Setup from Catalog Registry</p>
                      <div className="grid gap-2 sm:grid-cols-3">
                        <input
                          value={newSetupName}
                          onChange={(e) => setNewSetupName(e.target.value)}
                          placeholder="Setup name"
                          className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                        />
                        <select
                          aria-label="Pick Agent manifest"
                          value={pickedAgentUri}
                          onChange={(e) => setPickedAgentUri(e.target.value)}
                          className="rounded border border-slate-700 bg-slate-900 px-2 py-1.5 text-slate-200"
                        >
                          <option value="">Agent (optional)</option>
                          {registryAgents.map((a) => (
                            <option key={a.uri} value={a.uri}>
                              {a.name} ({a.uri})
                            </option>
                          ))}
                        </select>
                        <select
                          aria-label="Pick Model manifest"
                          value={pickedModelUri}
                          onChange={(e) => setPickedModelUri(e.target.value)}
                          className="rounded border border-slate-700 bg-slate-900 px-2 py-1.5 text-slate-200"
                        >
                          <option value="">Model override (optional)</option>
                          {registryModels.map((m) => (
                            <option key={m.uri} value={m.uri}>
                              {m.name} ({m.provider ?? "?"})
                            </option>
                          ))}
                        </select>
                      </div>
                      <button
                        type="button"
                        onClick={appendRegistrySetupToSweep}
                        className="rounded border border-indigo-700 bg-indigo-950/60 px-3 py-1 text-indigo-200 hover:bg-indigo-900"
                      >
                        + Insert Setup into sweep.yaml
                      </button>
                    </div>

                    <div className="space-y-2">
                      <p className="font-semibold text-slate-200">Add Question DAG Node</p>
                      <div className="grid gap-2 sm:grid-cols-3">
                        <input
                          value={newQuestionId}
                          onChange={(e) => setNewQuestionId(e.target.value)}
                          placeholder="Question ID (q2)"
                          className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                        />
                        <input
                          value={newQuestionDependsOn}
                          onChange={(e) => setNewQuestionDependsOn(e.target.value)}
                          placeholder="depends_on (q1)"
                          className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                        />
                        <input
                          value={newQuestionInput}
                          onChange={(e) => setNewQuestionInput(e.target.value)}
                          placeholder="Input URI (optional)"
                          className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                        />
                      </div>
                      <div className="flex gap-2">
                        <input
                          value={newQuestionPrompt}
                          onChange={(e) => setNewQuestionPrompt(e.target.value)}
                          placeholder="Question prompt or prompt:// URI"
                          className="flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                        />
                        <button
                          type="button"
                          onClick={appendQuestionToSweep}
                          className="rounded border border-indigo-700 bg-indigo-950/60 px-3 py-1 text-indigo-200 hover:bg-indigo-900"
                        >
                          + Add Node
                        </button>
                      </div>
                    </div>
                  </div>

                  <div className="grid gap-4 xl:grid-cols-2">
                    <label className="block space-y-1">
                      <span className="font-mono text-slate-400">sweep.yaml</span>
                      <textarea
                        rows={16}
                        value={cfgSweepYaml}
                        onChange={(e) => setCfgSweepYaml(e.target.value)}
                        placeholder="Declarative provrun sweep specification (setups with agent:// or model://, questions DAG)..."
                        className="w-full rounded border border-slate-700 bg-slate-950 p-3 font-mono text-slate-100"
                      />
                    </label>
                    <WorkflowDagDiagram
                      serverDag={
                        lintResult && lastLintedYaml !== null && cfgSweepYaml === lastLintedYaml
                          ? (lintResult.dag ?? null)
                          : cfgSweepYaml === (configData?.sweep_yaml ?? "")
                            ? (configData?.dag ?? null)
                            : null
                      }
                      yamlText={cfgSweepYaml}
                      title="Live Sweep DAG Preview"
                      subtitle="Updates live as you edit sweep.yaml or add question nodes"
                      emptyMessage="Add questions under questions: to preview the workflow DAG."
                      compact
                    />
                  </div>
                </div>
              )}

              <div className="flex flex-wrap items-center gap-2 border-t border-slate-800 pt-3">
                <input
                  value={cfgMessage}
                  onChange={(e) => setCfgMessage(e.target.value)}
                  placeholder="Commit message"
                  className="min-w-56 flex-1 rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
                />
                <button
                  type="submit"
                  disabled={savingConfig || !configData?.writable}
                  onClick={() => void handleSaveEvalConfig()}
                  className="rounded-lg bg-emerald-600 px-4 py-1.5 font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
                >
                  {savingConfig ? "Committing..." : "Commit Config"}
                </button>
              </div>
            </>
          )}
        </div>
      )}

      {/* TAB 2: Multi-Axis Filterable Runs & Run Detail Stepper */}
      {activeTab === "runs" &&
        (selectedRunId ? (
          <RunDetailStepper
            runs={runsData?.runs ?? []}
            currentRunId={selectedRunId}
            experimentUri={selectedExp}
            onSelectRun={openStepperRun}
            onBackToList={() => {
              setSelectedRunId(null);
              onNavigate(evalWorkbenchPath(selectedExp, "runs", filters, null));
            }}
            onNavigate={onNavigate}
            onRefresh={() => void loadTabData()}
            onAuthExpired={onAuthExpired}
          />
        ) : (
          <div className="space-y-4">
            {/* Multi-axis URL-synced Filter Bar */}
            <div className="flex flex-wrap items-center gap-2 rounded-xl border border-slate-800 bg-slate-900 p-3 text-xs">
              <select
                aria-label="Filter by Question"
                value={filters.question ?? ""}
                onChange={(e) => updateFilter("question", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">All Questions</option>
                {filters.question && !(runsData?.facets.questions ?? []).includes(filters.question) && (
                  <option value={filters.question}>{filters.question.slice(0, 48)}</option>
                )}
                {(runsData?.facets.questions ?? []).map((q) => (
                  <option key={q} value={q}>
                    {q.slice(0, 48)}
                  </option>
                ))}
              </select>
              <select
                aria-label="Filter by Setup"
                value={filters.setup ?? ""}
                onChange={(e) => updateFilter("setup", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">All Setups</option>
                {(runsData?.facets.setups ?? []).map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>
              <select
                aria-label="Filter by Model"
                value={filters.model ?? ""}
                onChange={(e) => updateFilter("model", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">All Models</option>
                {(runsData?.facets.models ?? []).map((m) => (
                  <option key={m} value={m}>
                    {m}
                  </option>
                ))}
              </select>
              <select
                aria-label="Filter by Status"
                value={filters.status ?? ""}
                onChange={(e) => updateFilter("status", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">All Statuses</option>
                {(runsData?.facets.statuses ?? []).map((st) => (
                  <option key={st} value={st}>
                    {st}
                  </option>
                ))}
              </select>
              <select
                aria-label="Filter by Disagreement"
                value={filters.disagree ?? ""}
                onChange={(e) => updateFilter("disagree", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">Agreement: Any</option>
                <option value="true">Human / Judge Disagree</option>
                <option value="false">Agree Only</option>
              </select>
              <select
                aria-label="Filter by Elo Status"
                value={filters.elo_status ?? ""}
                onChange={(e) => updateFilter("elo_status", e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
              >
                <option value="">Elo: Any</option>
                <option value="voted">Voted</option>
                <option value="unvoted">Unvoted</option>
              </select>
              {Object.keys(filters).length > 0 && (
                <button
                  type="button"
                  onClick={() => openFilteredRuns({})}
                  className="rounded-lg border border-slate-700 px-2.5 py-1.5 text-slate-300 hover:border-rose-500 hover:text-rose-200"
                >
                  Clear Filters
                </button>
              )}
              <span className="ml-auto font-mono text-slate-400">
                {runsData?.total ?? 0} runs (press &darr; to open stepper)
              </span>
            </div>

            {/* Catalog-backed Saved Filters bar */}
            {selectedExp && (
              <div className="flex flex-wrap items-center gap-2 rounded-xl border border-slate-800 bg-slate-900/70 px-3 py-2 text-xs">
                <span className="font-medium text-slate-400">Saved Filters:</span>
                {savedFilters.length === 0 && <span className="text-slate-500">None yet</span>}
                {savedFilters.map((sf) => (
                  <span
                    key={sf.name}
                    className={`inline-flex items-center gap-1 rounded-lg border px-2 py-0.5 ${
                      filters.saved_filter === sf.name
                        ? "border-indigo-500 bg-indigo-950/70 text-indigo-200"
                        : "border-slate-700 bg-slate-950 text-slate-300"
                    }`}
                  >
                    <button
                      type="button"
                      onClick={() => openFilteredRuns({ ...sf.filters, saved_filter: sf.name })}
                      className="font-mono hover:text-white"
                    >
                      {sf.name}
                    </button>
                    <button
                      type="button"
                      aria-label={`Delete saved filter ${sf.name}`}
                      onClick={() => void handleDeleteFilterPreset(sf.name)}
                      className="ml-0.5 text-slate-500 hover:text-rose-400"
                    >
                      &times;
                    </button>
                  </span>
                ))}
                <form onSubmit={(e) => void handleSaveFilterPreset(e)} className="ml-auto flex items-center gap-1.5">
                  <input
                    value={newFilterName}
                    onChange={(e) => setNewFilterName(e.target.value)}
                    placeholder="Preset name..."
                    className="w-32 rounded border border-slate-700 bg-slate-950 px-2 py-1 font-mono text-white"
                  />
                  <button
                    type="submit"
                    disabled={savingFilter || !newFilterName.trim()}
                    className="rounded border border-indigo-700 bg-indigo-950/60 px-2.5 py-1 text-indigo-200 hover:bg-indigo-900 disabled:opacity-50"
                  >
                    Save Filter
                  </button>
                </form>
              </div>
            )}

            <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
              <table className="min-w-full divide-y divide-slate-800 text-left text-xs">
                <thead className="bg-slate-900/90 uppercase text-slate-400">
                  <tr>
                    <th className="px-3 py-2.5">Run ID</th>
                    <th className="px-3 py-2.5">Question</th>
                    <th className="px-3 py-2.5">Setup / Model</th>
                    <th className="px-3 py-2.5">Status</th>
                    <th className="px-3 py-2.5">Composite</th>
                    <th className="px-3 py-2.5">Cost / Latency</th>
                    <th className="px-3 py-2.5">Flags</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/80">
                  {loading && (
                    <tr>
                      <td colSpan={7} className="px-4 py-6 text-center text-slate-400">
                        Loading filtered runs...
                      </td>
                    </tr>
                  )}
                  {!loading && (runsData?.runs.length ?? 0) === 0 && (
                    <tr>
                      <td colSpan={7} className="px-4 py-6 text-center text-slate-500">
                        No runs match the active filters.
                      </td>
                    </tr>
                  )}
                  {!loading &&
                    (runsData?.runs ?? []).map((r) => (
                      <tr
                        key={r.run_id}
                        onClick={() => openStepperRun(r.run_id)}
                        className="cursor-pointer hover:bg-slate-800/60"
                      >
                        <td className="px-3 py-2.5 font-mono text-indigo-300">{r.run_id}</td>
                        <td className="max-w-xs truncate px-3 py-2.5 text-slate-200">{r.question_key}</td>
                        <td className="px-3 py-2.5 font-mono text-slate-300">
                          {r.setup} <span className="text-slate-500">/ {r.model}</span>
                        </td>
                        <td className="px-3 py-2.5">{r.status}</td>
                        <td className="px-3 py-2.5 font-semibold text-indigo-300">
                          {r.composite_score !== null ? `${(r.composite_score * 100).toFixed(1)}%` : "—"}
                        </td>
                        <td className="px-3 py-2.5 font-mono text-slate-300">
                          {formatUsd(r.cost_usd)} &middot; {formatMs(r.latency_ms)}
                        </td>
                        <td className="px-3 py-2.5 space-x-1">
                          {r.disagree && (
                            <span className="rounded bg-amber-950 px-1.5 py-0.5 text-[10px] text-amber-300">
                              disagree
                            </span>
                          )}
                          {r.elo_votes > 0 && (
                            <span className="rounded bg-indigo-950 px-1.5 py-0.5 text-[10px] text-indigo-300">
                              {r.elo_votes} Elo
                            </span>
                          )}
                          {r.bodies_redacted && (
                            <span className="rounded bg-slate-800 px-1.5 py-0.5 text-[10px] text-slate-400">
                              redacted
                            </span>
                          )}
                        </td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </div>
          </div>
        ))}

      {/* TAB 3: Sweeps & Jobs */}
      {activeTab === "jobs" && (
        <div className="grid gap-6 lg:grid-cols-3">
          <div className="space-y-4 lg:col-span-2">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-base font-semibold text-white">
                  Sweep YAML Launcher
                  <HelpTip
                    title="DAG Sweep Launcher"
                    body="Validate (lint) and execute a multi-setup, multi-question DAG sweep via provrun. Each cell becomes an immutable run committed to provcat."
                    uri="experiment://org/domain/env/project/exp_name"
                    docPath="provrun-features.html"
                  />
                </h2>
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
              <div className="mt-3 grid gap-2 text-xs sm:grid-cols-2 lg:grid-cols-5">
                <select
                  aria-label="Sweep runtime"
                  value={sweepRuntime}
                  onChange={(e) => setSweepRuntime(e.target.value)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
                >
                  <option value="">Runtime: default</option>
                  <option value="none">Runtime: none</option>
                  <option value="bwrap">Runtime: bwrap</option>
                  <option value="sandbox_exec">Runtime: sandbox_exec</option>
                  <option value="single_container">Runtime: single_container</option>
                </select>
                <input
                  type="text"
                  aria-label="Sweep surface"
                  value={sweepSurface}
                  onChange={(e) => setSweepSurface(e.target.value)}
                  placeholder="Optional surface"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <input
                  type="text"
                  aria-label="Sweep profile pin"
                  value={sweepProfilePin}
                  onChange={(e) => setSweepProfilePin(e.target.value)}
                  placeholder="Optional profile_pin"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <input
                  type="text"
                  aria-label="Sweep session ID"
                  value={sweepSessionId}
                  onChange={(e) => setSweepSessionId(e.target.value)}
                  placeholder="Optional session_id"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <label className="flex items-center gap-2 rounded-lg border border-slate-800 bg-slate-950/60 px-2.5 py-1.5 text-slate-300">
                  <input
                    type="checkbox"
                    checked={sweepExternalFacing}
                    onChange={(e) => setSweepExternalFacing(e.target.checked)}
                  />
                  External-facing
                </label>
              </div>
              <div className="mt-4 flex flex-wrap items-center gap-3">
                <button
                  type="button"
                  disabled={jobRunning}
                  onClick={() => void handleLaunchSweep()}
                  className="rounded-lg bg-indigo-600 px-4 py-2 text-sm font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                >
                  {jobRunning ? "Sweep running..." : "Launch Sweep"}
                </button>
                <button
                  type="button"
                  onClick={() => void handleLintSweep()}
                  className="rounded-lg border border-slate-600 px-3.5 py-2 text-sm font-medium text-slate-200 hover:border-indigo-400"
                >
                  Lint Sweep
                </button>
                {jobRunning && activeJob && (
                  <button
                    type="button"
                    onClick={() => void handleCancelActiveJob()}
                    className="rounded-lg border border-rose-700 px-3 py-2 text-xs font-medium text-rose-300 hover:bg-rose-950/60"
                  >
                    Cancel Execution
                  </button>
                )}
              </div>
              {lintResult && (() => {
                const lintErrors = lintResult.issues.filter((iss) => iss.severity === "error");
                const lintWarnings = lintResult.issues.filter((iss) => iss.severity === "warning");
                return (
                  <div
                    className={`mt-4 rounded-lg border p-3 text-xs ${
                      lintResult.ok
                        ? "border-emerald-700/60 bg-emerald-950/40 text-emerald-200"
                        : "border-rose-700/60 bg-rose-950/40 text-rose-200"
                    }`}
                  >
                    <p className="font-semibold">
                      {lintResult.ok ? "Lint passed" : `Lint failed (${lintErrors.length} error(s))`}
                      {lintWarnings.length > 0 ? ` · ${lintWarnings.length} warning(s)` : ""}
                    </p>
                    {lintErrors.length > 0 && (
                      <ul className="mt-2 list-disc space-y-1 pl-4 text-rose-200">
                        {lintErrors.map((iss, idx) => (
                          <li key={`err-${idx}`}>
                            {iss.path ? <span className="font-mono font-semibold">{iss.path}: </span> : null}
                            {iss.message}
                          </li>
                        ))}
                      </ul>
                    )}
                    {lintWarnings.length > 0 && (
                      <ul className="mt-2 list-disc space-y-1 pl-4 text-amber-200">
                        {lintWarnings.map((iss, idx) => (
                          <li key={`warn-${idx}`}>
                            {iss.path ? <span className="font-mono font-semibold">{iss.path}: </span> : null}
                            {iss.message}
                          </li>
                        ))}
                      </ul>
                    )}
                  </div>
                );
              })()}
            </div>
          </div>

          <div className="space-y-4">
            <WorkflowDagDiagram
              serverDag={lintResult && lastLintedYaml !== null && sweepYaml === lastLintedYaml ? (lintResult.dag ?? null) : null}
              yamlText={sweepYaml}
              title="Question DAG Preview"
              subtitle="Live topological wavefronts and Mermaid flowchart from sweep YAML"
              emptyMessage="Add questions to preview depends_on order."
            />
            <button
              type="button"
              onClick={() => setSweepYaml(defaultSweepYaml(defaultOrg, selectedExp))}
              className="rounded border border-slate-700 px-2.5 py-1 text-xs text-slate-300 hover:border-indigo-500"
            >
              Reset YAML template
            </button>
          </div>
        </div>
      )}

      {/* TAB 4: Judges & Agreement */}
      {activeTab === "judges" && (
        <div className="space-y-6">
          {/* Cohen's kappa + confusion matrices */}
          {Object.keys(assessmentsData?.agreement ?? {}).length > 0 && (
            <div className="grid gap-4 md:grid-cols-2">
              {Object.entries(assessmentsData?.agreement ?? {}).map(([metric, stat]) => (
                <div key={metric} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <div className="flex items-baseline justify-between">
                    <h3 className="text-sm font-semibold text-white">
                      Agreement: {metric}
                      <HelpTip
                        title="Cohen's Kappa & Agreement"
                        body="Measures inter-rater agreement between human reviewers and automated judge runs on this metric, including the full confusion matrix."
                        docPath="provui.html"
                      />
                    </h3>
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
              <h3 className="text-sm font-semibold text-white">
                Record Human Assessment
                <HelpTip
                  title="Human Assessments"
                  body="Record a ground-truth human grade (numeric or boolean) with rationale on a run or span; used to calibrate automated LLM judges."
                  docPath="provui.html"
                />
              </h3>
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
              <h3 className="text-sm font-semibold text-white">
                Run Automated Judge Pass
                <HelpTip
                  title="Automated Judges"
                  body="Run deterministic rules (contains, regex), LLM RubricJudge, gold-answer ReferenceJudge, tool-capable AgenticJudge, or pairwise EloJudge. LLM judges create audited child runs with full Judge Traces."
                  docPath="provrun-features.html"
                />
              </h3>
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
                  onChange={(e) => setJudgeMode(e.target.value as JudgeMode)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                >
                  <option value="contains">Deterministic contains</option>
                  <option value="regex">Deterministic regex</option>
                  <option value="llm">LLM Rubric Judge</option>
                  <option value="reference">Reference Answer Judge</option>
                  <option value="agentic">Agentic Tool Judge</option>
                  <option value="elo">Automated Elo Pairwise</option>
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
                {(judgeMode === "llm" || judgeMode === "agentic" || judgeMode === "elo" || judgeMode === "reference") && (
                  <input
                    type="text"
                    value={judgeModel}
                    onChange={(e) => setJudgeModel(e.target.value)}
                    placeholder={
                      judgeMode === "reference" || judgeMode === "elo"
                        ? "optional model (blank = deterministic)"
                        : "openai/gpt-4o-mini"
                    }
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  />
                )}
              </div>
              {judgeMode === "reference" && (
                <div className="grid gap-2 sm:grid-cols-2">
                  <input
                    type="text"
                    value={judgeRefUri}
                    onChange={(e) => setJudgeRefUri(e.target.value)}
                    placeholder="Catalog answer:// URI (or leave blank for inline text)"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white"
                  />
                  <input
                    type="text"
                    value={judgeRefText}
                    onChange={(e) => setJudgeRefText(e.target.value)}
                    placeholder="Inline reference answer text"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
                  />
                </div>
              )}
              {judgeMode === "agentic" && (
                <input
                  type="text"
                  value={judgeTools}
                  onChange={(e) => setJudgeTools(e.target.value)}
                  placeholder="Optional tools (comma-separated, e.g. grep_file)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white"
                />
              )}
              <input
                type="text"
                value={judgeRubric}
                onChange={(e) => setJudgeRubric(e.target.value)}
                placeholder="Rubric description"
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-white"
              />
              <div className="grid gap-2 text-xs sm:grid-cols-2 lg:grid-cols-5">
                <select
                  aria-label="Judge runtime"
                  value={judgeRuntime}
                  onChange={(e) => setJudgeRuntime(e.target.value)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-slate-200"
                >
                  <option value="">Runtime: default</option>
                  <option value="none">Runtime: none</option>
                  <option value="bwrap">Runtime: bwrap</option>
                  <option value="sandbox_exec">Runtime: sandbox_exec</option>
                  <option value="single_container">Runtime: single_container</option>
                </select>
                <input
                  type="text"
                  aria-label="Judge surface"
                  value={judgeSurface}
                  onChange={(e) => setJudgeSurface(e.target.value)}
                  placeholder="Optional surface"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <input
                  type="text"
                  aria-label="Judge profile pin"
                  value={judgeProfilePin}
                  onChange={(e) => setJudgeProfilePin(e.target.value)}
                  placeholder="Optional profile_pin"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <input
                  type="text"
                  aria-label="Judge session ID"
                  value={judgeSessionId}
                  onChange={(e) => setJudgeSessionId(e.target.value)}
                  placeholder="Optional session_id"
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                />
                <label className="flex items-center gap-2 rounded-lg border border-slate-800 bg-slate-950/60 px-2.5 py-1.5 text-slate-300">
                  <input
                    type="checkbox"
                    checked={judgeExternalFacing}
                    onChange={(e) => setJudgeExternalFacing(e.target.checked)}
                  />
                  External-facing
                </label>
              </div>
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

          {/* Judge Version Progression Table */}
          {progressionRows.length > 0 && (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <h3 className="text-sm font-semibold text-white">
                Judge Version Progression
                <HelpTip
                  title="Judge Version Progression"
                  body="Tracks how automated judge accuracy and Cohen's kappa evolve as you iterate on judge prompts and models."
                  docPath="provui.html"
                />
              </h3>
              <div className="mt-3 overflow-x-auto">
                <table className="w-full text-left">
                  <thead className="border-b border-slate-800 text-slate-400">
                    <tr>
                      <th className="py-2 pr-3">Metric</th>
                      <th className="px-2 py-2">Judge / Mode</th>
                      <th className="px-2 py-2">Experiment Pin</th>
                      <th className="px-2 py-2">Count</th>
                      <th className="px-2 py-2">Mean</th>
                      <th className="px-2 py-2">Pass Rate</th>
                      <th className="px-2 py-2">Human &kappa;</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70">
                    {progressionRows.map((row, idx) => (
                      <tr key={`${row.metric_name}-${row.judge}-${row.experiment_pin}-${idx}`}>
                        <td className="py-2 pr-3 font-semibold text-indigo-300">{row.metric_name}</td>
                        <td className="px-2 py-2 font-mono text-slate-200">
                          {row.judge} <span className="text-slate-500">({row.judge_mode})</span>
                        </td>
                        <td className="max-w-xs truncate px-2 py-2 font-mono text-[11px] text-slate-400">
                          {row.experiment_pin}
                        </td>
                        <td className="px-2 py-2 text-slate-300">{row.count}</td>
                        <td className="px-2 py-2 font-mono text-white">
                          {row.mean_score !== null ? `${(row.mean_score * 100).toFixed(1)}%` : "—"}
                        </td>
                        <td className="px-2 py-2 font-mono text-emerald-300">
                          {row.pass_rate !== null ? `${(row.pass_rate * 100).toFixed(1)}%` : "—"}
                        </td>
                        <td className="px-2 py-2 font-mono text-amber-300">
                          {row.kappa !== null ? `${row.kappa.toFixed(3)} (n=${row.agreement_pairs})` : "—"}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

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
                          {a.target_kind === "span" && (
                            <span
                              title={`Span ${a.target_id}`}
                              className="rounded bg-amber-500/20 px-1.5 py-0.5 font-mono text-[10px] text-amber-300"
                            >
                              span:{a.target_id.slice(0, 8)}
                            </span>
                          )}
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

      {/* TAB 5: Pairwise Arena */}
      {activeTab === "arena" && (
        <div className="space-y-6">
          {/* Blind A/B voting card */}
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
            <h2 className="text-base font-semibold text-white">
              Blind Pairwise A/B Arena
              <HelpTip
                title="Blind Pairwise Arena"
                body="Compare two anonymized answers to the same question side by side and vote A, B, Tie, or Both Bad to update live Elo rankings."
                docPath="provui.html"
              />
            </h2>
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
                <h3 className="text-sm font-semibold text-white">
                  Live Elo Rankings
                  <HelpTip
                    title="Elo Rankings"
                    body="Relative setup rankings computed from blind human pairwise votes and automated EloJudge runs."
                    docPath="provui.html"
                  />
                </h3>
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

      {/* TABS 6-8: Experiment-scoped Prompts, Skills & Answers */}
      {(activeTab === "prompts" || activeTab === "skills" || activeTab === "answers") && (
        <div className="space-y-4">
          {(() => {
            const expItem = experiments.find((e) => e.uri === selectedExp);
            const linkedProj = expItem?.project || expItem?.app;
            if (!linkedProj) return null;
            return (
              <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-slate-900 px-4 py-3 text-xs">
                <span className="text-slate-300">
                  Owning project: <span className="font-mono text-emerald-300">{linkedProj}</span>
                </span>
                <button
                  type="button"
                  onClick={() => onNavigate(appUriToPath(linkedProj, activeTab))}
                  className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-3 py-1 font-medium text-emerald-200 hover:bg-emerald-900"
                >
                  Open Project {activeTab} &rarr;
                </button>
              </div>
            );
          })()}
          <ScopedAssetsPanel
            assetKind={activeTab}
            scopeKind="experiment"
            scopeUri={selectedExp}
            subpath={initialAssetSubpath}
            searchQuery={searchQuery}
            onSelectSubpath={(nextSub) => onNavigate(evalWorkbenchPath(selectedExp, activeTab, undefined, null, nextSub))}
            onNavigate={onNavigate}
            onAuthExpired={onAuthExpired}
          />
        </div>
      )}
    </section>
  );
}
