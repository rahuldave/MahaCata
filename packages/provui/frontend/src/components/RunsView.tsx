import { useCallback, useEffect, useState } from "react";
import { ApiError, fetchRuns, showRun, verifyRunById } from "../api";
import type { RunDetailResponse, RunVerifyResponse, RunsListResponse } from "../types";
import { appUriToPath, dataUriToPath, expUriToPath, runPath } from "../urlState";

interface RunsViewProps {
  runId: string | null;
  searchQuery: string;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
}

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

export function RunsView({ runId, searchQuery, onNavigate, onAuthExpired }: RunsViewProps) {
  const [listData, setListData] = useState<RunsListResponse | null>(null);
  const [statusFilter, setStatusFilter] = useState<string>("");
  const [detail, setDetail] = useState<RunDetailResponse | null>(null);
  const [verifyRes, setVerifyRes] = useState<RunVerifyResponse | null>(null);
  const [verifying, setVerifying] = useState(false);
  const [error, setError] = useState<string | null>(null);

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
    setError(null);
    setVerifyRes(null);
    if (runId) {
      showRun(runId)
        .then(setDetail)
        .catch((err) => {
          setDetail(null);
          handleApiError(err);
        });
      return;
    }
    setDetail(null);
    fetchRuns({ status: statusFilter || undefined })
      .then(setListData)
      .catch(handleApiError);
  }, [runId, statusFilter, handleApiError]);

  async function handleVerify(id: string) {
    setVerifying(true);
    setError(null);
    try {
      const res = await verifyRunById(id);
      setVerifyRes(res);
    } catch (err) {
      handleApiError(err);
    } finally {
      setVerifying(false);
    }
  }

  // RUN DETAIL PAGE (/runs/{run_id})
  if (runId) {
    const run = detail?.run;
    return (
      <div className="space-y-6">
        {error && (
          <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
            {error}
          </div>
        )}

        {detail && run && (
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
                  {run.mode && <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-300">mode: {run.mode}</span>}
                  {run.model && <span className="font-mono text-slate-400">{run.model}</span>}
                </div>
                <h1 className="font-mono text-xl font-semibold text-white">{run.run_id}</h1>
                <div className="flex flex-wrap gap-3 text-xs text-slate-400">
                  {run.app_uri && (
                    <button
                      type="button"
                      onClick={() => onNavigate(appUriToPath(run.app_uri!))}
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

              <button
                type="button"
                disabled={verifying}
                onClick={() => void handleVerify(run.run_id)}
                className="rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
              >
                {verifying ? "Verifying..." : "Verify Evidence & Bundle"}
              </button>
            </div>

            {verifyRes && (
              <div
                className={`rounded-xl border p-4 text-xs ${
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

            <div className="grid gap-4 lg:grid-cols-2">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">Staged Inputs ({detail.inputs.length})</h2>
                {detail.inputs.length === 0 ? (
                  <p className="mt-2 text-xs text-slate-500">No staged inputs recorded.</p>
                ) : (
                  <ul className="mt-3 space-y-2 text-xs">
                    {detail.inputs.map((inp) => (
                      <li
                        key={`${inp.seq}-${inp.uri}`}
                        className="rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                      >
                        <button
                          type="button"
                          onClick={() => onNavigate(dataUriToPath(inp.uri))}
                          className="break-all text-left font-mono text-indigo-300 hover:underline"
                        >
                          {inp.uri}
                        </button>
                        {inp.pinned && (
                          <p className="mt-1 break-all font-mono text-[11px] text-slate-400">pinned: {inp.pinned}</p>
                        )}
                        {inp.sha256 && (
                          <p className="mt-0.5 font-mono text-[11px] text-slate-500">
                            sha256: {inp.sha256.slice(0, 16)}
                          </p>
                        )}
                      </li>
                    ))}
                  </ul>
                )}
              </section>

              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">Access Decisions ({detail.access.length})</h2>
                {detail.access.length === 0 ? (
                  <p className="mt-2 text-xs text-slate-500">No access decisions recorded.</p>
                ) : (
                  <ul className="mt-3 space-y-2 text-xs">
                    {detail.access.map((a) => (
                      <li
                        key={`${a.seq}-${a.uri}`}
                        className="rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span
                            className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${
                              a.decision === "granted"
                                ? "bg-emerald-950/80 text-emerald-300"
                                : "bg-rose-950/80 text-rose-300"
                            }`}
                          >
                            {a.decision} ({a.mode || "—"})
                          </span>
                          <span className="font-mono text-[11px] text-slate-500">seq {a.seq}</span>
                        </div>
                        <p className="mt-1 break-all font-mono text-[11px] text-slate-300">{a.uri}</p>
                        {a.reason && <p className="mt-0.5 text-[11px] text-slate-400">{a.reason}</p>}
                      </li>
                    ))}
                  </ul>
                )}
              </section>
            </div>

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Evidence Timeline ({detail.events.length} events)</h2>
              <div className="mt-3 overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-800 text-slate-400">
                      <th className="py-2 pr-3 font-medium">Seq</th>
                      <th className="px-2 py-2 font-medium">Event</th>
                      <th className="px-2 py-2 font-medium">Component</th>
                      <th className="px-2 py-2 font-medium">Time</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70 font-mono">
                    {detail.events.map((ev) => (
                      <tr key={ev.seq}>
                        <td className="py-2 pr-3 text-slate-500">{ev.seq}</td>
                        <td className="px-2 py-2 text-indigo-300">{ev.type}</td>
                        <td className="px-2 py-2 text-slate-300">{ev.component || "—"}</td>
                        <td className="px-2 py-2 text-[11px] text-slate-400">{ev.time}</td>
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

  // AUDIT & RUNS LEDGER (/audit)
  const q = searchQuery.trim().toLowerCase();
  const visibleRuns = (listData?.runs ?? []).filter((r) => {
    if (!q) return true;
    return (
      r.run_id.toLowerCase().includes(q) ||
      (r.app_uri || "").toLowerCase().includes(q) ||
      (r.experiment_id || "").toLowerCase().includes(q) ||
      (r.actor || "").toLowerCase().includes(q)
    );
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Audit &amp; Evidence</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">Runs ({visibleRuns.length})</h1>
          <p className="mt-1 text-xs text-slate-400">
            Click any run to inspect its evidence chain, staged inputs, access decisions and run cryptographic
            verification.
          </p>
        </div>

        <select
          aria-label="Filter by run status"
          value={statusFilter}
          onChange={(e) => setStatusFilter(e.target.value)}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white"
        >
          <option value="">All statuses</option>
          <option value="completed">completed</option>
          <option value="failed">failed</option>
        </select>
      </div>

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
          {error}
        </div>
      )}

      {listData && !listData.configured ? (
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
                    {r.app_uri ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(appUriToPath(r.app_uri!))}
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
                  <td colSpan={6} className="py-6 text-center text-slate-500">
                    No runs match the current filter.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
