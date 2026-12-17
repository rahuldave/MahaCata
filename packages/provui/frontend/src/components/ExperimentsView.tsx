import { useCallback, useEffect, useState } from "react";
import {
  ApiError,
  authorExperiment,
  compareExperiments,
  diffExperimentVersions,
  fetchExperiments,
  showExperiment,
} from "../api";
import type {
  ExperimentCompareResponse,
  ExperimentDetailResponse,
  ExperimentDiffResponse,
  ExperimentsListResponse,
} from "../types";
import { appUriToPath, compareExpsPath, dataUriToPath, evalWorkbenchPath, expUriToPath, runPath } from "../urlState";
import { HelpTip } from "./HelpTip";
import { RunLauncher } from "./RunLauncher";

interface ExperimentsViewProps {
  experimentUri: string | null;
  compareUris: string[];
  isComparePage: boolean;
  typeFilter: string;
  appFilter: string;
  defaultOrg: string;
  defaultActor: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

function compatLabel(basis: string): string {
  if (basis === "same_project_and_type") return "Compatible (same project & type)";
  if (basis === "same_project") return "Compatible (same project)";
  if (basis === "same_app_and_type") return "Compatible (same app & type)";
  if (basis === "same_app") return "Compatible (same app)";
  if (basis === "same_type") return "Compatible (same type)";
  if (basis === "same_experiment") return "Single experiment";
  return "Compatible (pairwise)";
}

export function ExperimentsView({
  experimentUri,
  compareUris,
  isComparePage,
  typeFilter,
  appFilter,
  defaultOrg,
  defaultActor,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: ExperimentsViewProps) {
  const [listData, setListData] = useState<ExperimentsListResponse | null>(null);
  const [detail, setDetail] = useState<ExperimentDetailResponse | null>(null);
  const [comparison, setComparison] = useState<ExperimentCompareResponse | null>(null);
  const [selectedForCompare, setSelectedForCompare] = useState<string[]>([]);
  const [showAuthorForm, setShowAuthorForm] = useState(false);
  const [showLauncher, setShowLauncher] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  // Author experiment form state
  const [expUriForm, setExpUriForm] = useState(`experiment://${defaultOrg}/domain/dev/project/new-exp`);
  const [expKindForm, setExpKindForm] = useState<"agent-eval" | "ml">("agent-eval");
  const [expDescForm, setExpDescForm] = useState("");
  const [expAppForm, setExpAppForm] = useState("");
  const [expTypeForm, setExpTypeForm] = useState("");
  const [expInputsForm, setExpInputsForm] = useState("");
  const [expMetricsForm, setExpMetricsForm] = useState("accuracy");
  const [expMsgForm, setExpMsgForm] = useState("commit experiment from provui");

  // Version diff state
  const [leftPin, setLeftPin] = useState("");
  const [rightPin, setRightPin] = useState("");
  const [diffRes, setDiffRes] = useState<ExperimentDiffResponse | null>(null);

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

  const compareUrisKey = compareUris.join("\0");

  useEffect(() => {
    setError(null);
    setNotice(null);
    setLeftPin("");
    setRightPin("");
    setDiffRes(null);
    setShowAuthorForm(false);
    setShowLauncher(false);
    if (isComparePage) {
      setDetail(null);
      const uris = compareUrisKey ? compareUrisKey.split("\0") : [];
      if (uris.length === 0) {
        setComparison(null);
        return;
      }
      compareExperiments(uris)
        .then(setComparison)
        .catch((err) => {
          setComparison(null);
          handleApiError(err);
        });
      return;
    }
    if (experimentUri) {
      setComparison(null);
      showExperiment(experimentUri)
        .then(setDetail)
        .catch((err) => {
          setDetail(null);
          handleApiError(err);
        });
      return;
    }
    setDetail(null);
    setComparison(null);
    fetchExperiments({ project: appFilter || undefined, type: typeFilter || undefined })
      .then(setListData)
      .catch(handleApiError);
  }, [isComparePage, compareUrisKey, experimentUri, appFilter, typeFilter, handleApiError]);

  function updateFilters(next: { type?: string; app?: string }) {
    const params = new URLSearchParams();
    const t = next.type !== undefined ? next.type : typeFilter;
    const a = next.app !== undefined ? next.app : appFilter;
    if (t) params.set("type", t);
    if (a) params.set("app", a);
    const qs = params.toString();
    onNavigate(qs ? `/experiments?${qs}` : "/experiments");
  }

  function toggleCompare(uri: string) {
    setSelectedForCompare((prev) => (prev.includes(uri) ? prev.filter((u) => u !== uri) : [...prev, uri]));
  }

  async function handleAuthorSubmit(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setNotice(null);
    try {
      const owner = expAppForm.trim();
      const res = await authorExperiment({
        uri: expUriForm.trim(),
        kind: expKindForm,
        description: expDescForm.trim(),
        project: owner || null,
        type: expTypeForm.trim() || null,
        inputs: expInputsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        metrics: expMetricsForm
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean),
        message: expMsgForm.trim() || "commit experiment from provui",
      });
      setNotice(`Committed ${res.pin} (sha256 ${res.sha256.slice(0, 12)}).`);
      setShowAuthorForm(false);
      if (experimentUri) {
        showExperiment(experimentUri).then(setDetail).catch(handleApiError);
      } else {
        fetchExperiments({ project: appFilter || undefined, type: typeFilter || undefined })
          .then(setListData)
          .catch(handleApiError);
      }
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleDiffVersions() {
    if (!leftPin || !rightPin) return;
    setError(null);
    try {
      setDiffRes(await diffExperimentVersions(leftPin, rightPin));
    } catch (err) {
      setDiffRes(null);
      handleApiError(err);
    }
  }

  const renderAuthorForm = () => (
    <form
      onSubmit={(e) => void handleAuthorSubmit(e)}
      className="space-y-3 rounded-xl border border-indigo-800/70 bg-slate-900 p-5 text-xs"
    >
      <div className="flex items-center justify-between">
        <h2 className="text-sm font-semibold text-white">Commit experiment.yaml Version</h2>
        <button type="button" onClick={() => setShowAuthorForm(false)} className="text-slate-400 hover:text-white">
          Cancel
        </button>
      </div>
      <div className="grid gap-2 md:grid-cols-3">
        <input
          required
          value={expUriForm}
          onChange={(e) => setExpUriForm(e.target.value)}
          placeholder="experiment://org/domain/env/project/name"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white md:col-span-2"
        />
        <select
          value={expKindForm}
          onChange={(e) => setExpKindForm(e.target.value as "agent-eval" | "ml")}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        >
          <option value="agent-eval">agent-eval</option>
          <option value="ml">ml</option>
        </select>
      </div>
      <input
        required
        value={expDescForm}
        onChange={(e) => setExpDescForm(e.target.value)}
        placeholder="Description / question this experiment answers"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
      />
      <div className="grid gap-2 md:grid-cols-2">
        <input
          value={expAppForm}
          onChange={(e) => setExpAppForm(e.target.value)}
          placeholder="Optional project://org/domain/env/name URI"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
        <input
          value={expTypeForm}
          onChange={(e) => setExpTypeForm(e.target.value)}
          placeholder="Optional compatibility type tag (e.g. revenue-qa)"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
      </div>
      <textarea
        rows={2}
        value={expInputsForm}
        onChange={(e) => setExpInputsForm(e.target.value)}
        placeholder="Declared input URIs (one per line)"
        className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
      />
      <div className="grid gap-2 md:grid-cols-2">
        <input
          value={expMetricsForm}
          onChange={(e) => setExpMetricsForm(e.target.value)}
          placeholder="Metrics (comma-separated)"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
        <input
          value={expMsgForm}
          onChange={(e) => setExpMsgForm(e.target.value)}
          placeholder="Commit message"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        />
      </div>
      <button type="submit" className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500">
        Commit Version
      </button>
    </form>
  );

  // COMPARISON PAGE (/experiments/compare?uris=...)
  if (isComparePage) {
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Experiment Comparison</p>
            <h1 className="mt-1 text-2xl font-semibold text-white">Compare Compatible Experiments</h1>
          </div>
          {comparison && (
            <span className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-3 py-1 text-xs font-medium text-emerald-300">
              {compatLabel(comparison.compatibility)}
            </span>
          )}
        </div>

        {error && (
          <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}

        {compareUris.length === 0 && (
          <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
            Select two or more compatible experiments from the Experiments list to compare their runs side by side.
          </p>
        )}

        {comparison && (
          <>
            <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
              {comparison.experiments.map((exp) => {
                const owner = exp.project || exp.app;
                return (
                <div key={exp.uri} className="rounded-xl border border-slate-800 bg-slate-900 p-4 text-xs">
                  <button
                    type="button"
                    onClick={() => onNavigate(expUriToPath(exp.uri))}
                    className="font-semibold text-indigo-300 hover:underline"
                  >
                    {shortName(exp.uri)}
                  </button>
                  <p className="mt-1 break-all font-mono text-[11px] text-slate-400">{exp.uri}</p>
                  <div className="mt-2 flex flex-wrap gap-1.5 text-[11px]">
                    {owner ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(appUriToPath(owner))}
                        className="rounded bg-indigo-950/80 px-1.5 py-0.5 text-indigo-300 hover:underline"
                      >
                        {owner.startsWith("project://") ? "project" : "app"}: {shortName(owner)}
                      </button>
                    ) : (
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-slate-400">standalone</span>
                    )}
                    {exp.type && (
                      <span className="rounded bg-slate-800 px-1.5 py-0.5 text-slate-200">type: {exp.type}</span>
                    )}
                    <span className="text-slate-400">
                      {exp.run_count} run{exp.run_count === 1 ? "" : "s"}
                    </span>
                  </div>
                </div>
                );
              })}
            </div>

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Combined Runs ({comparison.runs.length})</h2>
              <div className="mt-3 overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-800 text-slate-400">
                      <th className="py-2 pr-3 font-medium">Run ID</th>
                      <th className="px-2 py-2 font-medium">Experiment</th>
                      <th className="px-2 py-2 font-medium">App</th>
                      <th className="px-2 py-2 font-medium">Status</th>
                      <th className="px-2 py-2 font-medium">Model</th>
                      <th className="px-2 py-2 font-medium">Started</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70">
                    {comparison.runs.map((r) => (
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
                        <td className="px-2 py-2 font-mono text-slate-200">
                          {r.experiment_id ? shortName(r.experiment_id) : "—"}
                        </td>
                        <td className="px-2 py-2 font-mono text-slate-400">
                          {r.app_uri ? shortName(r.app_uri) : "standalone"}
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
                        <td className="px-2 py-2 font-mono text-slate-400">{r.model || "—"}</td>
                        <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{r.started_at || "—"}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          </>
        )}
      </div>
    );
  }

  // EXPERIMENT DETAIL PAGE (/experiments/{org}/{domain}/{env}/{project}/{name})
  if (experimentUri) {
    const exp = detail?.experiment;
    return (
      <div className="space-y-6">
        {error && (
          <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}

        {detail && exp && (
          <>
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-6">
              <div className="flex flex-wrap items-center gap-2 text-xs">
                {exp.manifest?.kind && (
                  <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-200">{exp.manifest.kind}</span>
                )}
                {exp.type && (
                  <button
                    type="button"
                    onClick={() => onNavigate(`/experiments?type=${encodeURIComponent(exp.type!)}`)}
                    className="rounded border border-indigo-800 bg-indigo-950/60 px-2 py-0.5 text-indigo-300 hover:bg-indigo-900"
                  >
                    type: {exp.type}
                  </button>
                )}
                {exp.project || exp.app ? (
                  <button
                    type="button"
                    onClick={() => onNavigate(appUriToPath((exp.project || exp.app)!))}
                    className="rounded border border-emerald-800 bg-emerald-950/50 px-2 py-0.5 text-emerald-300 hover:bg-emerald-900/60"
                  >
                    {(exp.project || exp.app)!.startsWith("project://") ? "Project" : "App"}:{" "}
                    {shortName((exp.project || exp.app)!)}
                  </button>
                ) : (
                  <span className="rounded bg-slate-800/80 px-2 py-0.5 text-slate-400">Standalone experiment</span>
                )}
              </div>
              <div className="flex flex-wrap items-start justify-between gap-4">
                <div>
                  <h1 className="mt-2 text-2xl font-semibold text-white">{shortName(exp.uri)}</h1>
                  {exp.manifest?.description && <p className="mt-1 text-sm text-slate-300">{exp.manifest.description}</p>}
                  <p className="mt-2 font-mono text-xs text-slate-400">{exp.uri}</p>
                </div>
                <div className="flex flex-wrap gap-2">
                  <button
                    type="button"
                    onClick={() => onNavigate(evalWorkbenchPath(exp.uri, "info"))}
                    className="rounded-lg border border-indigo-700 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900"
                  >
                    Open Workbench
                  </button>
                  {(["prompts", "skills", "answers"] as const).map((assetTab) => (
                    <button
                      key={assetTab}
                      type="button"
                      onClick={() => onNavigate(evalWorkbenchPath(exp.uri, assetTab))}
                      className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs font-medium capitalize text-slate-200 hover:border-indigo-500"
                    >
                      {assetTab}
                    </button>
                  ))}
                  <button
                    type="button"
                    onClick={() => setShowLauncher((v) => !v)}
                    className="rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
                  >
                    {showLauncher ? "Hide Launcher" : "Launch Run"}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setExpUriForm(exp.uri);
                      setExpKindForm((exp.manifest?.kind as "agent-eval" | "ml") || "agent-eval");
                      setExpDescForm(exp.manifest?.description || "");
                      setExpAppForm(exp.project || exp.app || "");
                      setExpTypeForm(exp.type || "");
                      setExpInputsForm((exp.manifest?.inputs ?? []).join("\n"));
                      setExpMetricsForm((exp.manifest?.metrics ?? []).join(", "));
                      setShowAuthorForm((v) => !v);
                    }}
                    className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs font-medium text-slate-200 hover:border-indigo-500"
                  >
                    {showAuthorForm ? "Close Editor" : "Commit New Version"}
                  </button>
                </div>
              </div>
              {exp.manifest && (exp.manifest.inputs.length > 0 || exp.manifest.metrics.length > 0) && (
                <div className="mt-4 grid gap-3 border-t border-slate-800 pt-4 text-xs sm:grid-cols-2">
                  <div>
                    <p className="font-medium text-slate-400">Declared Inputs</p>
                    <div className="mt-1 flex flex-wrap gap-1.5">
                      {exp.manifest.inputs.map((inp) => (
                        <button
                          key={inp}
                          type="button"
                          onClick={() => onNavigate(dataUriToPath(inp))}
                          className="rounded border border-slate-700 bg-slate-950 px-2 py-0.5 font-mono text-[11px] text-indigo-300 hover:border-indigo-500"
                        >
                          {shortName(inp)}
                        </button>
                      ))}
                    </div>
                  </div>
                  <div>
                    <p className="font-medium text-slate-400">Metrics</p>
                    <p className="mt-1 font-mono text-slate-300">
                      {exp.manifest.metrics.length > 0 ? exp.manifest.metrics.join(", ") : "—"}
                    </p>
                  </div>
                </div>
              )}
            </div>

            {notice && (
              <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
                {notice}
              </div>
            )}

            {showAuthorForm && renderAuthorForm()}

            {showLauncher && (
              <RunLauncher
                initial={{
                  experiment: exp.uri,
                  project: (exp.project || exp.app)?.startsWith("project://") ? (exp.project || exp.app)! : undefined,
                  app: (exp.app)?.startsWith("app://") ? exp.app : undefined,
                  inputs: exp.manifest?.inputs ?? [],
                }}
                defaultOrg={defaultOrg}
                defaultActor={defaultActor}
                onNavigate={onNavigate}
                onAuthExpired={onAuthExpired}
                onClose={() => setShowLauncher(false)}
              />
            )}

            {detail.versions.length >= 2 && (
              <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <h2 className="text-sm font-semibold text-white">Diff Experiment Versions</h2>
                <div className="flex flex-wrap items-center gap-2">
                  <select
                    aria-label="Left version pin"
                    value={leftPin}
                    onChange={(e) => setLeftPin(e.target.value)}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                  >
                    <option value="">Select left version...</option>
                    {detail.versions.map((v) => (
                      <option key={v.pin} value={v.pin}>
                        {v.pin.split("?at=commit:")[1]?.slice(0, 12) ?? v.pin} ({v.sha256.slice(0, 8)})
                      </option>
                    ))}
                  </select>
                  <span className="text-slate-400">vs</span>
                  <select
                    aria-label="Right version pin"
                    value={rightPin}
                    onChange={(e) => setRightPin(e.target.value)}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                  >
                    <option value="">Select right version...</option>
                    {detail.versions.map((v) => (
                      <option key={v.pin} value={v.pin}>
                        {v.pin.split("?at=commit:")[1]?.slice(0, 12) ?? v.pin} ({v.sha256.slice(0, 8)})
                      </option>
                    ))}
                  </select>
                  <button
                    type="button"
                    disabled={!leftPin || !rightPin}
                    onClick={() => void handleDiffVersions()}
                    className="rounded-lg bg-indigo-600 px-3 py-1.5 font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
                  >
                    Compare Versions
                  </button>
                </div>
                {diffRes && (
                  <div className="space-y-2 border-t border-slate-800 pt-3">
                    {diffRes.changes.length === 0 ? (
                      <p className="text-slate-400">No field differences between selected versions.</p>
                    ) : (
                      <ul className="space-y-1">
                        {diffRes.changes.map((c) => (
                          <li key={c.field} className="font-mono text-[11px] text-slate-300">
                            <span className="text-indigo-300">{c.field}</span>: {JSON.stringify(c.left)} &rarr;{" "}
                            {JSON.stringify(c.right)}
                          </li>
                        ))}
                      </ul>
                    )}
                    {diffRes.unified_diff && (
                      <pre className="max-h-60 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-[11px] text-slate-200">
                        {diffRes.unified_diff}
                      </pre>
                    )}
                  </div>
                )}
              </section>
            )}

            {/* Comparable Experiments */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">
                Comparable Experiments ({detail.comparable.length})
              </h2>
              {detail.comparable.length === 0 ? (
                <p className="mt-2 text-xs text-slate-500">
                  No other experiments share this experiment&apos;s app or compatibility type yet.
                </p>
              ) : (
                <div className="mt-3 grid gap-3 md:grid-cols-2">
                  {detail.comparable.map((other) => (
                    <div
                      key={other.uri}
                      className="flex items-center justify-between gap-3 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                    >
                      <div className="min-w-0">
                        <button
                          type="button"
                          onClick={() => onNavigate(expUriToPath(other.uri))}
                          className="font-semibold text-indigo-300 hover:underline"
                        >
                          {shortName(other.uri)}
                        </button>
                        <p className="truncate font-mono text-[11px] text-slate-400">
                          {other.project || other.app
                            ? `${(other.project || other.app)!.startsWith("project://") ? "project" : "app"}: ${shortName((other.project || other.app)!)}`
                            : "standalone"}
                          {other.type ? ` · type: ${other.type}` : ""} &middot; {other.runs} run
                          {other.runs === 1 ? "" : "s"}
                        </p>
                      </div>
                      <button
                        type="button"
                        onClick={() => onNavigate(compareExpsPath([exp.uri, other.uri]))}
                        className="shrink-0 rounded-lg border border-indigo-700 bg-indigo-950/60 px-2.5 py-1 font-medium text-indigo-200 hover:bg-indigo-900"
                      >
                        Compare
                      </button>
                    </div>
                  ))}
                </div>
              )}
            </section>

            {/* Versions & Runs */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">
                Pinned Versions ({detail.versions.length}) &amp; Runs ({detail.runs.length})
              </h2>
              <div className="mt-3 space-y-4">
                {detail.versions.map((ver) => (
                  <div key={ver.pin} className="rounded-lg border border-slate-800 bg-slate-950/70 p-4 text-xs">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-mono text-indigo-300">
                        commit: {ver.pin.split("?at=commit:")[1]?.slice(0, 12) ?? ver.pin}
                      </span>
                      <span className="font-mono text-[11px] text-slate-400">
                        sha256: {ver.sha256.slice(0, 12)} &middot; {ver.run_count} run
                        {ver.run_count === 1 ? "" : "s"}
                      </span>
                    </div>
                    <ul className="mt-2.5 space-y-1.5">
                      {ver.runs.map((r) => (
                        <li
                          key={r.run_id}
                          className="flex flex-wrap items-center justify-between gap-2 border-t border-slate-800/70 pt-1.5"
                        >
                          <button
                            type="button"
                            onClick={() => onNavigate(runPath(r.run_id))}
                            className="font-mono text-indigo-300 hover:underline"
                          >
                            {r.run_id}
                          </button>
                          <div className="flex items-center gap-2 text-[11px] text-slate-400">
                            <span
                              className={`rounded px-1.5 py-0.5 ${
                                r.status === "completed"
                                  ? "bg-emerald-950/80 text-emerald-300"
                                  : "bg-rose-950/80 text-rose-300"
                              }`}
                            >
                              {r.status}
                            </span>
                            <span>{r.model || "—"}</span>
                            <span>{r.started_at || ""}</span>
                          </div>
                        </li>
                      ))}
                    </ul>
                  </div>
                ))}
              </div>
            </section>
          </>
        )}
      </div>
    );
  }

  // EXPERIMENTS INDEX (/experiments)
  const q = searchQuery.trim().toLowerCase();
  const visibleExps = (listData?.experiments ?? []).filter((e) => {
    if (!q) return true;
    return (
      e.uri.toLowerCase().includes(q) ||
      (e.project || "").toLowerCase().includes(q) ||
      (e.app || "").toLowerCase().includes(q) ||
      (e.type || "").toLowerCase().includes(q)
    );
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Experiments</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Experiments ({visibleExps.length})
            <HelpTip
              title="Experiments"
              body="5-segment versioned folders inside a Project holding experiment.yaml and sweep.yaml. Select two or more experiments with runs to compare side by side, or open any experiment for Version Diff and the Evaluation Workbench."
              uri="experiment://org/domain/env/project/exp_name"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Every experiment belongs to a Project. Filter by project or compatibility <span className="font-mono">type</span>{" "}
            (such as <span className="font-mono">tutorial</span> or <span className="font-mono">tour</span>), compare
            compatible experiments, or open the Evaluation Workbench.
          </p>
        </div>

        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            onClick={() => setShowAuthorForm((v) => !v)}
            className="rounded-lg border border-slate-700 bg-slate-900 px-3.5 py-2 text-xs font-medium text-slate-200 hover:border-indigo-500"
          >
            {showAuthorForm ? "Close Form" : "+ Author Experiment"}
          </button>
          {selectedForCompare.length >= 2 && (
            <button
              type="button"
              onClick={() => onNavigate(compareExpsPath(selectedForCompare))}
              className="rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white hover:bg-indigo-500"
            >
              Compare Selected ({selectedForCompare.length})
            </button>
          )}
        </div>
      </div>

      {notice && (
        <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
          {notice}
        </div>
      )}

      {showAuthorForm && renderAuthorForm()}

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}

      {listData && !listData.configured ? (
        <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No SQLite evidence database is connected. Run <span className="font-mono text-slate-200">provu seed-demo</span>{" "}
          and pass <span className="font-mono text-slate-200">--evidence-db</span> to populate experiments and runs.
        </div>
      ) : (
        <>
          {/* Dynamic type chips + app filter populated straight from the DB */}
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="mr-1 text-xs text-slate-400">Type:</span>
              <button
                type="button"
                onClick={() => updateFilters({ type: "" })}
                className={`rounded-lg px-2.5 py-1 text-xs font-medium ${
                  !typeFilter
                    ? "bg-indigo-600 text-white"
                    : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                }`}
              >
                All
              </button>
              {(listData?.types ?? []).map((t) => (
                <button
                  key={t}
                  type="button"
                  onClick={() => updateFilters({ type: t })}
                  className={`rounded-lg px-2.5 py-1 font-mono text-xs ${
                    typeFilter === t
                      ? "bg-indigo-600 text-white"
                      : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                  }`}
                >
                  {t}
                </button>
              ))}
            </div>

            {(listData?.apps.length ?? 0) > 0 && (
              <select
                aria-label="Filter by project"
                value={appFilter}
                onChange={(e) => updateFilters({ app: e.target.value })}
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
              >
                <option value="">All projects</option>
                {(listData?.apps ?? []).map((a) => (
                  <option key={a} value={a}>
                    {shortName(a)} ({a})
                  </option>
                ))}
              </select>
            )}
          </div>

          <div className="space-y-2.5">
            {visibleExps.map((exp) => {
              const checked = selectedForCompare.includes(exp.uri);
              const canCompare = exp.runs > 0;
              const ownerProj = exp.project || exp.app;
              return (
                <div
                  key={exp.uri}
                  className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-900 p-4 text-xs"
                >
                  <div className="flex items-start gap-3">
                    <input
                      type="checkbox"
                      disabled={!canCompare}
                      title={canCompare ? "Select to compare" : "Needs at least 1 recorded run to compare"}
                      aria-label={`Select ${shortName(exp.uri)} to compare`}
                      checked={checked}
                      onChange={() => toggleCompare(exp.uri)}
                      className="mt-1 rounded border-slate-600 bg-slate-950 disabled:cursor-not-allowed disabled:opacity-40"
                    />
                    <div>
                      <button
                        type="button"
                        onClick={() => onNavigate(expUriToPath(exp.uri))}
                        className="text-sm font-semibold text-white hover:text-indigo-300 hover:underline"
                      >
                        {shortName(exp.uri)}
                      </button>
                      <p className="mt-0.5 font-mono text-[11px] text-slate-400">{exp.uri}</p>
                      <div className="mt-1.5 flex flex-wrap items-center gap-1.5 text-[11px]">
                        {ownerProj && (
                          <button
                            type="button"
                            onClick={() => onNavigate(appUriToPath(ownerProj))}
                            className="rounded bg-emerald-950/60 px-2 py-0.5 text-emerald-300 hover:underline"
                          >
                            project: {shortName(ownerProj)}
                          </button>
                        )}
                        {exp.type && (
                          <button
                            type="button"
                            onClick={() => updateFilters({ type: exp.type! })}
                            className="rounded bg-indigo-950/70 px-2 py-0.5 font-mono text-indigo-300"
                          >
                            type: {exp.type}
                          </button>
                        )}
                      </div>
                    </div>
                  </div>
                  <div className="flex items-center gap-2 font-mono text-[11px] text-slate-400">
                    <span>
                      {exp.versions} ver &middot; {exp.runs} run{exp.runs === 1 ? "" : "s"}
                    </span>
                    <button
                      type="button"
                      onClick={() => onNavigate(evalWorkbenchPath(exp.uri, "info"))}
                      className="rounded-lg border border-indigo-800 bg-indigo-950/60 px-2.5 py-1 text-indigo-200 hover:bg-indigo-900"
                    >
                      Workbench
                    </button>
                    <button
                      type="button"
                      onClick={() => onNavigate(expUriToPath(exp.uri))}
                      className="rounded-lg border border-slate-700 px-3 py-1 text-slate-200 hover:border-indigo-500"
                    >
                      Open &rarr;
                    </button>
                  </div>
                </div>
              );
            })}
            {visibleExps.length === 0 && (
              <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
                No experiments recorded for the active filter.
              </p>
            )}
          </div>
        </>
      )}
    </div>
  );
}
