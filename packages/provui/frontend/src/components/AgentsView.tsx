import { useCallback, useEffect, useState, type FormEvent } from "react";
import {
  ApiError,
  diffAgentVersions,
  fetchAgentManifests,
  fetchAgents,
  saveAgentManifest,
  showAgent,
  showAgentManifest,
} from "../api";
import type {
  AgentDetailResponse,
  AgentDiffResponse,
  AgentManifestShowResponse,
  AgentManifestsListResponse,
  AgentsListResponse,
} from "../types";
import { agentUriToPath, dataUriToPath, modelUriToPath, observedAgentPath, runPath } from "../urlState";
import { HelpTip } from "./HelpTip";
import { RunLauncher } from "./RunLauncher";

interface AgentsViewProps {
  agentUri: string | null;
  initialTab: string;
  versionAt: string;
  indexTab: "catalog" | "observed";
  observedAgentName: string | null;
  diffLeft: string;
  diffRight: string;
  defaultOrg: string;
  defaultActor: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] ?? uri;
}

function statusBadgeClass(status: string): string {
  switch (status) {
    case "pinned":
      return "bg-emerald-950/70 text-emerald-300 border-emerald-800";
    case "unpinned":
      return "bg-amber-950/70 text-amber-300 border-amber-800";
    case "literal":
      return "bg-slate-800 text-slate-300 border-slate-700";
    case "redacted":
      return "bg-purple-950/70 text-purple-300 border-purple-800";
    default:
      return "bg-rose-950/70 text-rose-300 border-rose-800";
  }
}

export function AgentsView({
  agentUri,
  initialTab,
  versionAt,
  indexTab,
  observedAgentName,
  diffLeft,
  diffRight,
  defaultOrg,
  defaultActor,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: AgentsViewProps) {
  const [manifestsData, setManifestsData] = useState<AgentManifestsListResponse | null>(null);
  const [observedList, setObservedList] = useState<AgentsListResponse | null>(null);
  const [detail, setDetail] = useState<AgentManifestShowResponse | null>(null);
  const [observedDetail, setObservedDetail] = useState<AgentDetailResponse | null>(null);
  const [diffData, setDiffData] = useState<AgentDiffResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [warnings, setWarnings] = useState<string[]>([]);

  const [activeTab, setActiveTab] = useState(initialTab || "overview");
  const [showCreate, setShowCreate] = useState(false);
  const [showLauncher, setShowLauncher] = useState(false);
  const [editorMode, setEditorMode] = useState<"structured" | "yaml">("structured");

  // Agent manifest form
  const [formUri, setFormUri] = useState(`agent://${defaultOrg}/risk/dev/new-analyst`);
  const [formModel, setFormModel] = useState(`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`);
  const [formPrompt, setFormPrompt] = useState("");
  const [formSkills, setFormSkills] = useState("");
  const [formTools, setFormTools] = useState("");
  const [formLimits, setFormLimits] = useState('{"max_turns": 6}');
  const [formRawYaml, setFormRawYaml] = useState("");
  const [formMessage, setFormMessage] = useState("commit agent manifest");
  const [saving, setSaving] = useState(false);

  // Observed diff selection
  const [leftSha, setLeftSha] = useState(diffLeft);
  const [rightSha, setRightSha] = useState(diffRight);

  useEffect(() => {
    setActiveTab(initialTab || "overview");
  }, [initialTab]);

  useEffect(() => {
    setLeftSha(diffLeft);
    setRightSha(diffRight);
  }, [diffLeft, diffRight]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load agents.");
    },
    [onAuthExpired],
  );

  const loadIndex = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      if (indexTab === "observed") {
        const res = await fetchAgents();
        setObservedList(res);
      } else {
        const res = await fetchAgentManifests(searchQuery || undefined);
        setManifestsData(res);
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setLoading(false);
    }
  }, [indexTab, searchQuery, handleApiError]);

  const loadManifestDetail = useCallback(async () => {
    if (!agentUri) return;
    setLoading(true);
    setError(null);
    try {
      const target = versionAt ? `${agentUri}?at=${versionAt}` : agentUri;
      const res = await showAgentManifest(target);
      setDetail(res);
      setFormUri(res.uri);
      setFormRawYaml(res.raw_yaml);
      if (res.agent) {
        setFormModel(res.agent.model);
        setFormPrompt(res.agent.system_prompt ?? "");
        setFormSkills(res.agent.skills.join("\n"));
        setFormTools(res.agent.tools.join(", "));
        setFormLimits(JSON.stringify(res.agent.limits ?? {}, null, 2));
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setLoading(false);
    }
  }, [agentUri, versionAt, handleApiError]);

  const loadObservedDetail = useCallback(async () => {
    if (!observedAgentName) return;
    setLoading(true);
    setError(null);
    try {
      const res = await showAgent(observedAgentName);
      setObservedDetail(res);
      const vers = res.agent.versions;
      const effLeft = diffLeft || (vers.length >= 2 ? vers[vers.length - 2].spec_sha256 : vers[0]?.spec_sha256 ?? "");
      const effRight = diffRight || (vers.length >= 1 ? vers[vers.length - 1].spec_sha256 : "");
      setLeftSha(effLeft);
      setRightSha(effRight);
      if (effLeft && effRight) {
        const d = await diffAgentVersions(observedAgentName, effLeft, effRight);
        setDiffData(d);
      } else {
        setDiffData(null);
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setLoading(false);
    }
  }, [observedAgentName, diffLeft, diffRight, handleApiError]);

  const resetCreateForm = useCallback(() => {
    setEditorMode("structured");
    setFormUri(`agent://${defaultOrg}/risk/dev/new-analyst`);
    setFormModel(`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`);
    setFormPrompt("");
    setFormSkills("");
    setFormTools("");
    setFormLimits('{"max_turns": 6}');
    setFormRawYaml("");
    setFormMessage("commit agent manifest");
  }, [defaultOrg]);

  useEffect(() => {
    if (observedAgentName) {
      setDetail(null);
      setShowCreate(false);
      void loadObservedDetail();
    } else if (agentUri) {
      setShowCreate(false);
      void loadManifestDetail();
    } else {
      setDetail(null);
      resetCreateForm();
      void loadIndex();
    }
  }, [observedAgentName, agentUri, loadObservedDetail, loadManifestDetail, loadIndex, resetCreateForm]);

  const copyUri = (text: string) => {
    if (navigator.clipboard) {
      void navigator.clipboard.writeText(text);
      setNotice(`Copied ${text}`);
    }
  };

  const handleSave = async (e: FormEvent, isCreate: boolean) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    setNotice(null);
    setWarnings([]);
    try {
      const targetUri = isCreate ? formUri.trim() : (agentUri ?? formUri.trim());
      let parsedLimits: Record<string, unknown> = {};
      if (editorMode === "structured" || isCreate) {
        if (formLimits.trim()) {
          parsedLimits = JSON.parse(formLimits) as Record<string, unknown>;
        }
      }
      const res =
        editorMode === "yaml" && !isCreate
          ? await saveAgentManifest({ uri: targetUri, yaml: formRawYaml, message: formMessage.trim() || "update agent" })
          : await saveAgentManifest({
              uri: targetUri,
              spec: {
                model: formModel.trim(),
                system_prompt: formPrompt.trim() || null,
                skills: formSkills
                  .split("\n")
                  .map((s) => s.trim())
                  .filter(Boolean),
                tools: formTools
                  .split(",")
                  .map((s) => s.trim())
                  .filter(Boolean),
                output_schema: isCreate ? null : (detail?.agent?.output_schema ?? null),
                limits: parsedLimits,
              },
              message: formMessage.trim() || "commit agent",
            });
      setNotice(`Committed ${res.uri} (${res.pinned})`);
      setWarnings(res.warnings);
      if (isCreate) {
        setShowCreate(false);
        onNavigate(agentUriToPath(res.uri));
      } else {
        await loadManifestDetail();
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  // OBSERVED AGENT VERSION HISTORY & SIDE-BY-SIDE DIFF (/agents/observed/{name})
  if (observedAgentName) {
    const versions = observedDetail?.agent.versions ?? [];
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Observed Agent Class</p>
            <h1 className="mt-1 text-2xl font-semibold text-white">{observedAgentName}</h1>
            <p className="mt-1 text-xs text-slate-400">
              {versions.length} recorded spec version(s) in SQLite &middot; compare immutable spec_sha256 digests side by side.
            </p>
          </div>
          <button
            type="button"
            onClick={() => onNavigate("/agents?tab=observed")}
            className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-300 hover:border-slate-500"
          >
            &larr; All Observed Agents
          </button>
        </div>

        {error && (
          <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}

        {versions.length > 0 && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-4">
            <div className="flex flex-wrap items-center gap-3">
              <label className="flex items-center gap-2">
                <span className="text-slate-400">Left SHA:</span>
                <select
                  value={leftSha}
                  onChange={(e) => {
                    const next = e.target.value;
                    setLeftSha(next);
                    onNavigate(observedAgentPath(observedAgentName, { left: next, right: rightSha }));
                  }}
                  className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                >
                  {versions.map((v) => (
                    <option key={v.spec_sha256} value={v.spec_sha256}>
                      {v.spec_sha256.slice(0, 12)} ({v.runs.length} runs)
                    </option>
                  ))}
                </select>
              </label>
              <label className="flex items-center gap-2">
                <span className="text-slate-400">Right SHA:</span>
                <select
                  value={rightSha}
                  onChange={(e) => {
                    const next = e.target.value;
                    setRightSha(next);
                    onNavigate(observedAgentPath(observedAgentName, { left: leftSha, right: next }));
                  }}
                  className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                >
                  {versions.map((v) => (
                    <option key={v.spec_sha256} value={v.spec_sha256}>
                      {v.spec_sha256.slice(0, 12)} ({v.runs.length} runs)
                    </option>
                  ))}
                </select>
              </label>
            </div>

            {diffData?.bodies_redacted && (
              <div className="rounded-lg border border-purple-800 bg-purple-950/40 px-3 py-2 text-purple-200">
                Body-tier fields (instructions, settings, output_schema, stream) are redacted because{" "}
                <span className="font-mono">evidence.bodies</span> is not granted for one or both first runs.
              </div>
            )}

            {diffData && (
              <div className="overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
                      <th className="px-2 py-2">Field</th>
                      <th className="px-2 py-2">Left ({diffData.left.spec_sha256.slice(0, 10)})</th>
                      <th className="px-2 py-2">Right ({diffData.right.spec_sha256.slice(0, 10)})</th>
                      <th className="px-2 py-2">Status</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70">
                    {diffData.fields.map((f) => (
                      <tr key={f.field} className={f.changed ? "bg-amber-950/20" : ""}>
                        <td className="px-2 py-2 font-mono text-slate-200">{f.field}</td>
                        <td className="px-2 py-2 font-mono text-slate-300 whitespace-pre-wrap">
                          {f.redacted ? <span className="text-purple-300">redacted</span> : JSON.stringify(f.left)}
                        </td>
                        <td className="px-2 py-2 font-mono text-slate-300 whitespace-pre-wrap">
                          {f.redacted ? <span className="text-purple-300">redacted</span> : JSON.stringify(f.right)}
                        </td>
                        <td className="px-2 py-2">
                          {f.redacted ? (
                            <span className="rounded bg-purple-950/70 px-1.5 py-0.5 text-[10px] text-purple-300">
                              redacted
                            </span>
                          ) : f.changed ? (
                            <span className="rounded bg-amber-950/70 px-1.5 py-0.5 text-[10px] text-amber-300">
                              changed
                            </span>
                          ) : (
                            <span className="text-slate-500">same</span>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}

        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
          <h2 className="text-sm font-semibold text-white">Recorded Versions ({versions.length})</h2>
          <div className="mt-3 space-y-2">
            {versions.map((v) => (
              <div key={v.spec_sha256} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-mono text-indigo-300">{v.spec_sha256}</span>
                  <span className="text-slate-400">
                    {v.runs.length} run(s) &middot; {v.created_at || "—"}
                  </span>
                </div>
                <div className="mt-2 flex flex-wrap gap-1.5">
                  {v.runs.slice(0, 8).map((rid) => (
                    <button
                      key={rid}
                      type="button"
                      onClick={() => onNavigate(runPath(rid))}
                      className="rounded border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[11px] text-indigo-300 hover:border-indigo-500"
                    >
                      {rid}
                    </button>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </section>
      </div>
    );
  }

  // CATALOG AGENT DETAIL (/agents/{org}/{domain}/{env}/{name})
  if (agentUri) {
    const ag = detail?.agent;
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Agent Registry</p>
            <h1 className="mt-1 text-2xl font-semibold text-white">{shortName(agentUri)}</h1>
            <p className="mt-1 font-mono text-xs text-slate-400">{detail?.pinned || agentUri}</p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {(detail?.commits.length ?? 0) > 0 && (
              <select
                aria-label="Agent version"
                value={versionAt}
                onChange={(e) => onNavigate(agentUriToPath(agentUri, { tab: activeTab, at: e.target.value }))}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-white"
              >
                <option value="">Latest (HEAD)</option>
                {(detail?.commits ?? []).map((c) => (
                  <option key={c.id} value={`commit:${c.id}`}>
                    {c.id.slice(0, 12)} — {c.message}
                  </option>
                ))}
              </select>
            )}
            <button
              type="button"
              onClick={() => copyUri(detail?.pinned || agentUri)}
              className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 hover:border-slate-500"
            >
              Copy URI
            </button>
            <button
              type="button"
              onClick={() => setShowLauncher((v) => !v)}
              className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-500"
            >
              {showLauncher ? "Close Launcher" : "Launch Run"}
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
        {warnings.length > 0 && (
          <div className="rounded-lg border border-amber-700 bg-amber-950/50 px-4 py-3 text-xs text-amber-200 space-y-1">
            {warnings.map((w, i) => (
              <p key={i}>Warning: {w}</p>
            ))}
          </div>
        )}

        {showLauncher && ag && (
          <RunLauncher
            initial={{
              agentName: shortName(agentUri),
              model: ag.model,
            }}
            defaultOrg={defaultOrg}
            defaultActor={defaultActor}
            onNavigate={onNavigate}
            onAuthExpired={onAuthExpired}
            onClose={() => setShowLauncher(false)}
          />
        )}

        <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
          {(["overview", "graph", "yaml", "runs", "permissions"] as const).map((tab) => (
            <button
              key={tab}
              role="tab"
              aria-selected={activeTab === tab}
              type="button"
              onClick={() => {
                setActiveTab(tab);
                onNavigate(agentUriToPath(agentUri, { tab, at: versionAt }));
              }}
              className={`rounded-lg px-3.5 py-1.5 font-medium capitalize transition ${
                activeTab === tab
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
              }`}
            >
              {tab === "yaml" ? "Manifest Editor" : tab === "graph" ? "Dependency Graph" : tab}
            </button>
          ))}
        </div>

        {loading && !detail && <p className="text-sm text-slate-400">Loading agent manifest...</p>}

        {detail && activeTab === "overview" && (
          <div className="grid gap-4 md:grid-cols-2 text-xs">
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 space-y-2">
              <h2 className="text-sm font-semibold text-white">
                Model &amp; Prompt
                <HelpTip
                  title="Pinned Model & System Prompt"
                  body="Immutable model:// and prompt:// commit pins bound to this version of agent.yaml."
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <p className="text-slate-400">Model</p>
              <p className="font-mono text-indigo-300 break-all">{ag?.model ?? "—"}</p>
              <p className="mt-2 text-slate-400">System Prompt</p>
              <p className="rounded border border-slate-800 bg-slate-950 p-2.5 font-mono text-slate-200 whitespace-pre-wrap">
                {ag?.system_prompt ?? "none"}
              </p>
            </section>
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 space-y-2">
              <h2 className="text-sm font-semibold text-white">
                Tools, Skills &amp; Limits
                <HelpTip
                  title="Agent Capabilities & Limits"
                  body="Pinned skill:// folders, tool names, turn limits, and token budgets declared in agent.yaml."
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <p className="text-slate-400">Tools ({ag?.tools.length ?? 0})</p>
              <div className="flex flex-wrap gap-1.5">
                {(ag?.tools.length ?? 0) === 0 ? (
                  <span className="text-slate-500">none</span>
                ) : (
                  (ag?.tools ?? []).map((t) => (
                    <span key={t} className="rounded bg-slate-800 px-2 py-0.5 font-mono text-slate-200">
                      {t}
                    </span>
                  ))
                )}
              </div>
              <p className="mt-2 text-slate-400">Output Schema</p>
              <p className="font-mono text-slate-300">{ag?.output_schema ? "Configured (JSON Schema)" : "Free-form text"}</p>
              <p className="mt-2 text-slate-400">Limits</p>
              <pre className="rounded border border-slate-800 bg-slate-950 p-2 font-mono text-[11px] text-slate-300">
                {JSON.stringify(ag?.limits ?? {}, null, 2)}
              </pre>
            </section>
          </div>
        )}

        {detail && activeTab === "graph" && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-3">
            <h2 className="text-sm font-semibold text-white">
              Dependency Graph
              <HelpTip
                title="Agent Dependency Graph"
                body="Shows every pinned model://, prompt://, and skill:// URI referenced by this agent manifest."
                docPath="nouns-and-uris.html"
              />
            </h2>
            <p className="text-slate-400">
              Linked <span className="font-mono">model://</span>, <span className="font-mono">prompt://</span> and{" "}
              <span className="font-mono">skill://</span> pins resolved under your active permissions.
            </p>
            <div className="space-y-2">
              {detail.dependencies.map((dep, idx) => {
                const targetUri = dep.canonical_uri || dep.uri;
                const clickable =
                  Boolean(targetUri) && (dep.status === "pinned" || dep.status === "unpinned");
                return (
                  <div
                    key={`${dep.kind}-${idx}`}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3.5 py-2.5"
                  >
                    <div className="min-w-0 flex-1">
                      <span className="mr-2 rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] uppercase text-slate-300">
                        {dep.kind}
                      </span>
                      {clickable && targetUri ? (
                        <button
                          type="button"
                          onClick={() =>
                            onNavigate(
                              dep.kind === "model" ? modelUriToPath(dep.uri || targetUri) : dataUriToPath(dep.uri || targetUri),
                            )
                          }
                          className="font-mono text-indigo-300 hover:underline break-all text-left"
                        >
                          {dep.uri || targetUri}
                        </button>
                      ) : (
                        <span className="font-mono text-slate-300 break-all">{dep.uri ?? dep.value ?? "—"}</span>
                      )}
                    </div>
                    <span className={`rounded border px-2 py-0.5 font-mono text-[10px] ${statusBadgeClass(dep.status)}`}>
                      {dep.status}
                    </span>
                  </div>
                );
              })}
            </div>
          </section>
        )}

        {detail && activeTab === "yaml" && (
          <form onSubmit={(e) => void handleSave(e, false)} className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <div className="flex items-center justify-between">
              <h2 className="text-sm font-semibold text-white">Edit agent.yaml</h2>
              <div className="flex gap-2">
                <button
                  type="button"
                  onClick={() => setEditorMode("structured")}
                  className={`rounded-lg px-2.5 py-1 font-medium ${
                    editorMode === "structured" ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
                  }`}
                >
                  Structured
                </button>
                <button
                  type="button"
                  onClick={() => setEditorMode("yaml")}
                  className={`rounded-lg px-2.5 py-1 font-medium ${
                    editorMode === "yaml" ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
                  }`}
                >
                  Raw YAML
                </button>
              </div>
            </div>
            {editorMode === "structured" ? (
              <div className="space-y-3">
                <label className="block space-y-1">
                  <span className="text-slate-400">Model (model:// URI or bare model)</span>
                  <input
                    required
                    value={formModel}
                    onChange={(e) => setFormModel(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                  />
                </label>
                <label className="block space-y-1">
                  <span className="text-slate-400">System Prompt (prompt:// URI or literal)</span>
                  <textarea
                    rows={4}
                    value={formPrompt}
                    onChange={(e) => setFormPrompt(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 p-2.5 font-mono text-white"
                  />
                </label>
                <div className="grid gap-3 sm:grid-cols-2">
                  <label className="space-y-1">
                    <span className="text-slate-400">Tools (comma-separated)</span>
                    <input
                      value={formTools}
                      onChange={(e) => setFormTools(e.target.value)}
                      className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                    />
                  </label>
                  <label className="space-y-1">
                    <span className="text-slate-400">Skills (one skill:// URI per line)</span>
                    <textarea
                      rows={3}
                      value={formSkills}
                      onChange={(e) => setFormSkills(e.target.value)}
                      className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
                    />
                  </label>
                </div>
                <label className="block space-y-1">
                  <span className="text-slate-400">Limits (JSON object)</span>
                  <textarea
                    rows={3}
                    value={formLimits}
                    onChange={(e) => setFormLimits(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
                  />
                </label>
              </div>
            ) : (
              <textarea
                rows={16}
                value={formRawYaml}
                onChange={(e) => setFormRawYaml(e.target.value)}
                className="w-full rounded border border-slate-700 bg-slate-950 p-3 font-mono text-slate-100"
              />
            )}
            <div className="flex flex-wrap items-center gap-2 border-t border-slate-800 pt-3">
              <input
                value={formMessage}
                onChange={(e) => setFormMessage(e.target.value)}
                placeholder="Commit message"
                className="min-w-56 flex-1 rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
              />
              <button
                type="submit"
                disabled={saving || !detail.writable}
                className="rounded-lg bg-emerald-600 px-4 py-1.5 font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
              >
                {saving ? "Committing..." : "Commit Agent"}
              </button>
            </div>
          </form>
        )}

        {detail && activeTab === "runs" && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <h2 className="text-sm font-semibold text-white">Executed Runs ({detail.runs.length})</h2>
            {detail.runs.length === 0 ? (
              <p className="mt-3 text-slate-500">No runs recorded for this agent manifest yet.</p>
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
                    <span className="text-slate-400">
                      {r.status} &middot; {r.started_at || "—"}
                    </span>
                  </div>
                ))}
              </div>
            )}
          </section>
        )}

        {detail && activeTab === "permissions" && (
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <h2 className="text-sm font-semibold text-white">Effective Permissions</h2>
            <p className="mt-0.5 font-mono text-[11px] text-slate-400">
              {detail.permissions.resource} &middot; broker: {detail.permissions.broker}
            </p>
            <div className="mt-3 overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
                    <th className="px-2 py-1.5">Role</th>
                    <th className="px-2 py-1.5">Action</th>
                    <th className="px-2 py-1.5">Decision</th>
                    <th className="px-2 py-1.5">Reason</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/70">
                  {detail.permissions.effective.map((row, idx) => (
                    <tr key={`${row.role}-${row.action}-${idx}`}>
                      <td className="px-2 py-1.5 text-slate-200">{row.role}</td>
                      <td className="px-2 py-1.5 font-mono text-slate-300">{row.action}</td>
                      <td className="px-2 py-1.5">{row.decision}</td>
                      <td className="px-2 py-1.5 text-slate-400">{row.reason}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        )}
      </div>
    );
  }

  // INDEX VIEW (/agents?tab=catalog|observed)
  const manifests = manifestsData?.agents ?? [];
  const observed = (observedList?.agents ?? []).filter((a) => {
    const q = searchQuery.trim().toLowerCase();
    return !q || a.id.toLowerCase().includes(q);
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Registries</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Agents
            <HelpTip
              title="Agents Registry & Observed Classes"
              body="Switch between Catalog Manifests (promoted agent.yaml commits referencing pinned models, prompts, and skills) and Observed Classes (agent specs discovered from provevi runs with version diff)."
              uri="agent://org/domain/env/name"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Browse versioned <span className="font-mono text-indigo-300">agent://</span> catalog manifests or diff
            observed SQLite <span className="font-mono">spec_sha256</span> versions.
          </p>
        </div>
        {indexTab === "catalog" && (
          <button
            type="button"
            onClick={() => {
              setShowCreate((v) => {
                if (!v) resetCreateForm();
                return !v;
              });
            }}
            className="rounded-lg bg-indigo-600 px-3.5 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
          >
            {showCreate ? "Close Drawer" : "+ Register Agent"}
          </button>
        )}
      </div>

      <div role="tablist" className="flex gap-2 border-b border-slate-800 pb-3 text-xs">
        <button
          role="tab"
          aria-selected={indexTab === "catalog"}
          type="button"
          onClick={() => onNavigate("/agents")}
          className={`rounded-lg px-3.5 py-1.5 font-medium ${
            indexTab === "catalog"
              ? "bg-indigo-600 text-white"
              : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
          }`}
        >
          Catalog Manifests ({manifests.length})
        </button>
        <button
          role="tab"
          aria-selected={indexTab === "observed"}
          type="button"
          onClick={() => onNavigate("/agents?tab=observed")}
          className={`rounded-lg px-3.5 py-1.5 font-medium ${
            indexTab === "observed"
              ? "bg-indigo-600 text-white"
              : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
          }`}
        >
          Observed Classes ({observed.length})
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

      {indexTab === "catalog" && showCreate && (
        <form onSubmit={(e) => void handleSave(e, true)} className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
          <h2 className="text-sm font-semibold text-white">Register Agent Manifest</h2>
          <input
            required
            value={formUri}
            onChange={(e) => setFormUri(e.target.value)}
            placeholder={`agent://${defaultOrg}/risk/dev/revenue-analyst`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
          <input
            required
            value={formModel}
            onChange={(e) => setFormModel(e.target.value)}
            placeholder={`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
          <textarea
            rows={3}
            value={formPrompt}
            onChange={(e) => setFormPrompt(e.target.value)}
            placeholder="System prompt (prompt:// URI or literal instructions)"
            className="w-full rounded border border-slate-700 bg-slate-950 p-2 font-mono text-white"
          />
          <div className="flex items-center gap-2">
            <input
              value={formMessage}
              onChange={(e) => setFormMessage(e.target.value)}
              placeholder="Commit message"
              className="flex-1 rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
            />
            <button
              type="submit"
              disabled={saving}
              className="rounded-lg bg-emerald-600 px-4 py-1.5 font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
            >
              {saving ? "Saving..." : "Commit Agent"}
            </button>
          </div>
        </form>
      )}

      {loading ? (
        <p className="text-sm text-slate-400">Loading agents...</p>
      ) : indexTab === "catalog" ? (
        manifests.length === 0 ? (
          <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
            No cataloged agent manifests discovered.
          </p>
        ) : (
          <div className="grid gap-4 md:grid-cols-2">
            {manifests.map((ag) => (
              <div
                key={ag.uri}
                className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs"
              >
                <div>
                  <div className="flex items-start justify-between gap-2">
                    <button
                      type="button"
                      onClick={() => onNavigate(agentUriToPath(ag.uri))}
                      className="text-left text-base font-semibold text-white hover:text-indigo-300"
                    >
                      {ag.name}
                    </button>
                    <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[10px] text-slate-300">
                      {ag.tools.length} tools &middot; {ag.skills_count} skills
                    </span>
                  </div>
                  <p className="mt-1 font-mono text-[11px] text-slate-400 break-all">{ag.uri}</p>
                  <p className="mt-2 font-mono text-[11px] text-indigo-300 break-all">model: {ag.model ?? "—"}</p>
                </div>
                <div className="mt-4 flex items-center justify-between border-t border-slate-800 pt-3">
                  <span className="font-mono text-[10px] text-slate-500">sha: {ag.sha256?.slice(0, 10) ?? "—"}</span>
                  <div className="flex gap-2">
                    <button
                      type="button"
                      onClick={() => copyUri(ag.uri)}
                      className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:border-slate-500"
                    >
                      Copy URI
                    </button>
                    <button
                      type="button"
                      onClick={() => onNavigate(agentUriToPath(ag.uri))}
                      className="rounded bg-indigo-600/20 px-2 py-0.5 text-[11px] text-indigo-300 hover:bg-indigo-600/40"
                    >
                      Inspect &rarr;
                    </button>
                  </div>
                </div>
              </div>
            ))}
          </div>
        )
      ) : observed.length === 0 ? (
        <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No observed agent classes recorded in SQLite.
        </p>
      ) : (
        <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
          <table className="min-w-full divide-y divide-slate-800 text-left text-xs">
            <thead className="bg-slate-900/90 uppercase text-slate-400">
              <tr>
                <th className="px-3 py-2.5">Agent Class</th>
                <th className="px-3 py-2.5">Versions</th>
                <th className="px-3 py-2.5">Runs</th>
                <th className="px-3 py-2.5">First Observed</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {observed.map((a) => (
                <tr key={a.id} className="hover:bg-slate-800/40">
                  <td className="px-3 py-2.5">
                    <button
                      type="button"
                      onClick={() => onNavigate(observedAgentPath(a.id))}
                      className="font-mono text-indigo-300 hover:underline"
                    >
                      {a.id}
                    </button>
                  </td>
                  <td className="px-3 py-2.5 font-mono text-slate-300">{a.versions}</td>
                  <td className="px-3 py-2.5 font-mono text-slate-300">{a.runs}</td>
                  <td className="px-3 py-2.5 font-mono text-[11px] text-slate-400">{a.created_at || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
