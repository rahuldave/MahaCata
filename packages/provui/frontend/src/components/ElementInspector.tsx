import { useEffect, useState } from "react";
import { ApiError, fetchCatalogPermissions, fetchEvidenceLineage } from "../api";
import { ROLES, type CatalogPermissionsResponse, type LineageResponse } from "../types";

interface ElementInspectorProps {
  resource: string;
  kind: "uri" | "store" | "scheme" | "entry" | "stage";
  showLineage?: boolean;
  initialTab?: "permissions" | "lineage";
  hideTabs?: boolean;
  onAuthExpired: () => void;
  onOpenRun?: (runId: string) => void;
}

export function ElementInspector({
  resource,
  kind,
  showLineage = true,
  initialTab = "permissions",
  hideTabs = false,
  onAuthExpired,
  onOpenRun,
}: ElementInspectorProps) {
  const [activeTab, setActiveTab] = useState<"permissions" | "lineage">(initialTab);
  const [perms, setPerms] = useState<CatalogPermissionsResponse | null>(null);
  const [lineage, setLineage] = useState<LineageResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  useEffect(() => {
    if (!showLineage && activeTab === "lineage") {
      setActiveTab("permissions");
    }
  }, [showLineage, activeTab]);

  useEffect(() => {
    if (!resource) return;
    let alive = true;
    setLoading(true);
    setError(null);
    const reqs: [Promise<CatalogPermissionsResponse>, Promise<LineageResponse | null>] = [
      fetchCatalogPermissions(resource, kind),
      showLineage ? fetchEvidenceLineage(resource) : Promise.resolve(null),
    ];
    Promise.all(reqs)
      .then(([p, l]) => {
        if (!alive) return;
        setPerms(p);
        setLineage(l);
      })
      .catch((err: unknown) => {
        if (!alive) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setError(err instanceof Error ? err.message : "Failed to load inspector metadata.");
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [resource, kind, showLineage, onAuthExpired]);

  const actions = Array.from(new Set((perms?.effective ?? []).map((e) => e.action)));
  const matrix = new Map<string, { decision: string; reason: string; policy: string }>();
  for (const item of perms?.effective ?? []) {
    matrix.set(`${item.role}::${item.action}`, item);
  }

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 pb-3">
        <div>
          <p className="text-xs font-semibold uppercase tracking-wider text-indigo-400">
            Element Inspector ({kind})
          </p>
          <p className="mt-0.5 break-all font-mono text-sm text-white">{resource}</p>
        </div>
        {!hideTabs && (
          <div className="flex gap-2">
            <button
              type="button"
              onClick={() => setActiveTab("permissions")}
              className={`rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                activeTab === "permissions"
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 text-slate-300 hover:border-slate-500"
              }`}
            >
              Permissions
            </button>
            {showLineage && (
              <button
                type="button"
                onClick={() => setActiveTab("lineage")}
                className={`rounded-lg px-3 py-1.5 text-xs font-medium transition ${
                  activeTab === "lineage"
                    ? "bg-indigo-600 text-white"
                    : "border border-slate-700 text-slate-300 hover:border-slate-500"
                }`}
              >
                Used by runs {lineage ? `(${lineage.runs.length})` : ""}
              </button>
            )}
          </div>
        )}
      </div>

      {error && (
        <div role="alert" className="mt-4 rounded-lg border border-rose-800 bg-rose-950/60 px-3 py-2 text-xs text-rose-200">
          {error}
        </div>
      )}

      {loading && !perms && <p className="mt-4 text-xs text-slate-400">Loading inspector data...</p>}

      {activeTab === "permissions" && perms && (
        <div className="mt-4 space-y-5">
          <div>
            <div className="mb-2 flex items-center justify-between">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Effective Permissions (Broker: {perms.broker})
              </h3>
              {perms.read_only && (
                <span className="rounded border border-amber-700 bg-amber-950/70 px-2 py-0.5 text-[11px] text-amber-300">
                  Read-only store
                </span>
              )}
            </div>
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-800 text-slate-400">
                    <th className="py-2 pr-3 font-medium">Role</th>
                    {actions.map((action) => (
                      <th key={action} className="px-2 py-2 font-mono font-medium">
                        {action}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/70">
                  {ROLES.map((role) => (
                    <tr key={role}>
                      <td className="py-2 pr-3 font-medium text-slate-200">{role}</td>
                      {actions.map((action) => {
                        const cell = matrix.get(`${role}::${action}`);
                        const granted = cell?.decision === "grant";
                        return (
                          <td key={action} className="px-2 py-2" title={cell?.reason}>
                            <span
                              className={`inline-block rounded px-2 py-0.5 text-[11px] font-medium ${
                                granted
                                  ? "bg-emerald-950/80 text-emerald-300 ring-1 ring-emerald-800/70"
                                  : "bg-slate-800 text-slate-400 ring-1 ring-slate-700"
                              }`}
                            >
                              {granted ? `Granted (${cell?.policy})` : "Unavailable"}
                            </span>
                          </td>
                        );
                      })}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div className="grid gap-4 md:grid-cols-2">
            <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-4">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Active Scope &amp; Boundary
              </h3>
              <dl className="mt-2 space-y-1.5 text-xs">
                <div className="flex justify-between gap-2">
                  <dt className="text-slate-400">Tenant owner</dt>
                  <dd className="font-mono text-slate-200">{perms.scope.tenant ?? "shared / admin"}</dd>
                </div>
                <div className="flex justify-between gap-2">
                  <dt className="text-slate-400">Store boundary</dt>
                  <dd className="font-mono text-slate-200">{perms.scope.store?.boundary ?? "config-only"}</dd>
                </div>
                <div className="flex justify-between gap-2">
                  <dt className="text-slate-400">Config writable</dt>
                  <dd className="text-slate-200">{perms.scope.config_writable ? "Yes" : "Read-only"}</dd>
                </div>
                <div className="flex justify-between gap-2">
                  <dt className="text-slate-400">Active hooks</dt>
                  <dd className="font-mono text-slate-200">
                    {perms.scope.hooks.length > 0 ? perms.scope.hooks.join(", ") : "none"}
                  </dd>
                </div>
              </dl>
            </div>

            <div className="rounded-lg border border-dashed border-slate-700 bg-slate-950/50 p-4">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-400">
                Policy Rules (Phase 6 Broker Slot)
              </h3>
              <p className="mt-2 text-xs text-slate-300">{perms.policy_placeholder}</p>
              <p className="mt-2 text-[11px] text-slate-500">
                Grant ID: <span className="font-mono">{perms.grant_id}</span>
              </p>
            </div>
          </div>
        </div>
      )}

      {activeTab === "lineage" && showLineage && (
        <div className="mt-4">
          {!lineage?.configured ? (
            <p className="rounded-lg border border-slate-800 bg-slate-950/60 p-4 text-xs text-slate-400">
              {lineage?.note ?? "No SQLite evidence database configured (set PROVUI_EVIDENCE_DB)."}
            </p>
          ) : lineage.runs.length === 0 ? (
            <p className="rounded-lg border border-slate-800 bg-slate-950/60 p-4 text-xs text-slate-400">
              No recorded runs staged <span className="font-mono text-slate-200">{resource}</span> as an input yet.
            </p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-800 text-slate-400">
                    <th className="py-2 pr-3 font-medium">Run ID</th>
                    <th className="px-2 py-2 font-medium">Status</th>
                    <th className="px-2 py-2 font-medium">Actor</th>
                    <th className="px-2 py-2 font-medium">Agent / Experiment</th>
                    <th className="px-2 py-2 font-medium">Pinned Version Read</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/70">
                  {lineage.runs.map((run) => (
                    <tr key={run.run_id}>
                      <td className="py-2 pr-3 font-mono text-indigo-300">
                        {onOpenRun ? (
                          <button
                            type="button"
                            onClick={() => onOpenRun(run.run_id)}
                            className="hover:underline"
                          >
                            {run.run_id}
                          </button>
                        ) : (
                          run.run_id
                        )}
                      </td>
                      <td className="px-2 py-2 text-slate-200">{run.status}</td>
                      <td className="px-2 py-2 text-slate-300">{run.actor ?? "—"}</td>
                      <td className="px-2 py-2 font-mono text-[11px] text-slate-300">
                        {run.agent_id ?? "—"}
                        {run.experiment_id ? ` / ${run.experiment_id}` : ""}
                      </td>
                      <td className="px-2 py-2 font-mono text-[11px] text-slate-300">
                        {run.inputs.map((inp) => (
                          <div key={inp.seq} className="break-all">
                            {inp.pinned ?? inp.uri}
                            {inp.sha256 ? ` (${inp.sha256.slice(0, 10)})` : ""}
                          </div>
                        ))}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      )}
    </section>
  );
}
