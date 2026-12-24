import { useCallback, useEffect, useState } from "react";
import { ApiError, fetchImageDetail, fetchImages, refreshImage } from "../api";
import type { ImageDetailResponse, ImagesListResponse, RegistryPermissionsMatrix, RegistryRunRow } from "../types";
import { dataUriToPath, imageUriToPath, runPath } from "../urlState";

interface ImagesViewProps {
  imageUri: string | null;
  initialTab: string;
  versionAt: string;
  initialOrigin: string;
  initialKind: string;
  initialSourceKind: string;
  initialEnv: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const IMAGE_KINDS = ["worker", "base", "harness", "tool", "service"] as const;

function shortDigest(value?: string | null): string {
  if (!value) return "—";
  return value.length > 22 ? `${value.slice(0, 19)}...` : value;
}

function OriginBadge({ origin }: { origin: string }) {
  const isExt = origin === "ext";
  return (
    <span
      className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${
        isExt ? "bg-amber-950/70 text-amber-300 ring-1 ring-amber-800/60" : "bg-indigo-950/70 text-indigo-300 ring-1 ring-indigo-800/60"
      }`}
    >
      {isExt ? "External" : "Own"}
    </span>
  );
}

function StageBadges({ stages }: { stages: Record<string, string> }) {
  const entries = Object.entries(stages);
  if (entries.length === 0) return null;
  return (
    <div className="flex flex-wrap gap-1">
      {entries.map(([name, target]) => (
        <span
          key={name}
          title={`${name} -> ${target}`}
          className="rounded bg-emerald-950/70 px-1.5 py-0.5 font-mono text-[10px] font-medium text-emerald-300 ring-1 ring-emerald-800/60"
        >
          stage:{name}
        </span>
      ))}
    </div>
  );
}

function CopyDigestButton({ value }: { value: string }) {
  const [copied, setCopied] = useState(false);
  const handleCopy = () => {
    void navigator.clipboard?.writeText(value).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    });
  };
  return (
    <button
      type="button"
      onClick={handleCopy}
      title={value}
      className="inline-flex items-center gap-1.5 rounded border border-slate-700 bg-slate-950 px-2 py-0.5 font-mono text-[11px] text-slate-200 hover:border-indigo-500 hover:text-white"
    >
      <span>{shortDigest(value)}</span>
      <span className="text-[10px] text-indigo-400">{copied ? "Copied" : "Copy"}</span>
    </button>
  );
}

function PermissionsTable({ matrix }: { matrix: RegistryPermissionsMatrix }) {
  return (
    <div className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
      <h2 className="text-sm font-semibold text-white">Effective Permissions</h2>
      <p className="font-mono text-[11px] text-slate-400">
        resource: {matrix.resource} &middot; broker: {matrix.broker} &middot; {matrix.read_only ? "read-only" : "writable"}
      </p>
      <div className="overflow-x-auto">
        <table className="w-full text-left text-xs">
          <thead>
            <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
              <th className="px-2 py-2">Role</th>
              <th className="px-2 py-2">Action</th>
              <th className="px-2 py-2">Decision</th>
              <th className="px-2 py-2">Policy</th>
              <th className="px-2 py-2">Reason</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/70">
            {matrix.effective.map((row, idx) => (
              <tr key={`${row.role}-${row.action}-${idx}`}>
                <td className="px-2 py-1.5 font-medium text-slate-200">{row.role}</td>
                <td className="px-2 py-1.5 font-mono text-slate-300">{row.action}</td>
                <td className="px-2 py-1.5">
                  <span
                    className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${
                      row.decision === "grant" ? "bg-emerald-950/70 text-emerald-300" : "bg-rose-950/70 text-rose-300"
                    }`}
                  >
                    {row.decision}
                  </span>
                </td>
                <td className="px-2 py-1.5 font-mono text-slate-400">{row.policy}</td>
                <td className="px-2 py-1.5 text-slate-400">{row.reason}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function RunsTable({
  title,
  subtitle,
  runs,
  onNavigate,
}: {
  title: string;
  subtitle: string;
  runs: RegistryRunRow[];
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
}) {
  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
      <h2 className="text-sm font-semibold text-white">
        {title} ({runs.length})
      </h2>
      <p className="mt-0.5 text-[11px] text-slate-400">{subtitle}</p>
      {runs.length === 0 ? (
        <p className="mt-3 text-slate-500">No matching runs recorded.</p>
      ) : (
        <div className="mt-3 overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
                <th className="px-2 py-2">Run ID</th>
                <th className="px-2 py-2">Status</th>
                <th className="px-2 py-2">Scope</th>
                <th className="px-2 py-2">Agent</th>
                <th className="px-2 py-2">Started</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {runs.map((r) => (
                <tr key={r.run_id} className="hover:bg-slate-800/40">
                  <td className="px-2 py-2">
                    <button
                      type="button"
                      onClick={() => onNavigate(runPath(r.run_id))}
                      className="font-mono text-indigo-300 hover:underline"
                    >
                      {r.run_id}
                    </button>
                  </td>
                  <td className="px-2 py-2 text-slate-300">{r.status}</td>
                  <td className="px-2 py-2 font-mono text-slate-400">
                    {r.org}/{r.domain}/{r.env}
                  </td>
                  <td className="px-2 py-2 font-mono text-slate-300">{r.agent_id || "—"}</td>
                  <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{r.started_at || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

export function ImagesView({
  imageUri,
  initialTab,
  versionAt,
  initialOrigin,
  initialKind,
  initialSourceKind,
  initialEnv,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: ImagesViewProps) {
  const [listData, setListData] = useState<ImagesListResponse | null>(null);
  const [detail, setDetail] = useState<ImageDetailResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [reloadSeq, setReloadSeq] = useState(0);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [originFilter, setOriginFilter] = useState(initialOrigin);
  const [kindFilter, setKindFilter] = useState(initialKind);
  const [sourceKindFilter, setSourceKindFilter] = useState(initialSourceKind);
  const [envFilter, setEnvFilter] = useState(initialEnv);

  useEffect(() => {
    setOriginFilter(initialOrigin);
    setKindFilter(initialKind);
    setSourceKindFilter(initialSourceKind);
    setEnvFilter(initialEnv);
  }, [initialOrigin, initialKind, initialSourceKind, initialEnv]);

  const updateListFilters = useCallback(
    (next: { origin?: string; kind?: string; sourceKind?: string; env?: string }) => {
      const o = next.origin !== undefined ? next.origin : originFilter;
      const k = next.kind !== undefined ? next.kind : kindFilter;
      const s = next.sourceKind !== undefined ? next.sourceKind : sourceKindFilter;
      const e = next.env !== undefined ? next.env : envFilter;
      setOriginFilter(o);
      setKindFilter(k);
      setSourceKindFilter(s);
      setEnvFilter(e);
      if (!imageUri) {
        const params = new URLSearchParams();
        if (o) params.set("origin", o);
        if (k) params.set("kind", k);
        if (s) params.set("source_kind", s);
        if (e) params.set("env", e);
        if (searchQuery) params.set("q", searchQuery);
        const qs = params.toString();
        onNavigate(qs ? `/images?${qs}` : "/images", next.env !== undefined ? { replace: true } : undefined);
      }
    },
    [originFilter, kindFilter, sourceKindFilter, envFilter, imageUri, searchQuery, onNavigate],
  );

  const loadList = useCallback(() => {
    let active = true;
    setLoading(true);
    setError(null);
    fetchImages({
      origin: originFilter || undefined,
      kind: kindFilter || undefined,
      source_kind: sourceKindFilter || undefined,
      env: envFilter || undefined,
      q: searchQuery || undefined,
    })
      .then((res) => {
        if (active) setListData(res);
      })
      .catch((err: unknown) => {
        if (!active) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setError(err instanceof Error ? err.message : "Failed to load cataloged images.");
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [originFilter, kindFilter, sourceKindFilter, envFilter, searchQuery, onAuthExpired]);

  useEffect(() => {
    setDetail(null);
    setNotice(null);
  }, [imageUri]);

  const loadDetail = useCallback(() => {
    if (!imageUri) return () => undefined;
    let active = true;
    setLoading(true);
    setError(null);
    const fullUri = versionAt ? `${imageUri}?at=${versionAt}` : imageUri;
    fetchImageDetail(fullUri)
      .then((res) => {
        if (active) setDetail(res);
      })
      .catch((err: unknown) => {
        if (!active) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setDetail(null);
        setError(err instanceof Error ? err.message : "Failed to load image details.");
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [imageUri, versionAt, reloadSeq, onAuthExpired]);

  useEffect(() => {
    if (imageUri) {
      return loadDetail();
    }
    return loadList();
  }, [imageUri, loadDetail, loadList]);

  const activeDetail = imageUri && !error && detail && detail.uri === imageUri ? detail : null;

  const handleRefresh = async () => {
    if (!activeDetail) return;
    setRefreshing(true);
    setError(null);
    setNotice(null);
    try {
      const res = await refreshImage({ uri: activeDetail.uri });
      setNotice(res.changed ? `Updated to ${shortDigest(res.digest || res.image_id)}` : "Image digest is up to date.");
      if (res.changed && versionAt) {
        onNavigate(imageUriToPath(activeDetail.uri, { tab: initialTab || "overview" }));
      } else {
        setReloadSeq((n) => n + 1);
      }
    } catch (err: unknown) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Refresh failed.");
    } finally {
      setRefreshing(false);
    }
  };

  if (imageUri) {
    const activeTab = initialTab || "overview";
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <div className="flex flex-wrap items-center gap-2">
              <h1 className="font-mono text-xl font-semibold text-white">{imageUri}</h1>
              {activeDetail && <OriginBadge origin={activeDetail.origin} />}
              {activeDetail && <StageBadges stages={activeDetail.stages} />}
            </div>
            {activeDetail?.image.description && (
              <p className="mt-1 text-sm text-slate-400">{activeDetail.image.description}</p>
            )}
          </div>
          <div className="flex items-center gap-2">
            {activeDetail?.writable && (
              <button
                type="button"
                disabled={refreshing}
                onClick={() => void handleRefresh()}
                className="rounded-lg border border-indigo-700 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900/70 disabled:opacity-50"
              >
                {refreshing ? "Refreshing..." : "Refresh Digest"}
              </button>
            )}
            <button
              type="button"
              onClick={() => onNavigate("/images")}
              className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-300 hover:border-slate-500 hover:text-white"
            >
              All Images
            </button>
          </div>
        </div>

        {error && (
          <div className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-xs text-rose-200">{error}</div>
        )}
        {notice && (
          <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-xs text-emerald-200">
            {notice}
          </div>
        )}

        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 pb-2">
          <div className="flex gap-2">
            {(["overview", "yaml", "runs", "permissions"] as const).map((tab) => (
              <button
                key={tab}
                type="button"
                onClick={() => onNavigate(imageUriToPath(imageUri, { tab, at: versionAt }))}
                className={`rounded-lg px-3 py-1.5 text-xs font-medium capitalize ${
                  activeTab === tab
                    ? "bg-indigo-600/20 text-indigo-300 ring-1 ring-indigo-500/40"
                    : "text-slate-400 hover:bg-slate-800/70 hover:text-white"
                }`}
              >
                {tab}
              </button>
            ))}
          </div>
          {activeDetail && activeDetail.commits.length > 0 && (
            <label className="flex items-center gap-2 text-xs text-slate-400">
              <span>Revision</span>
              <select
                value={versionAt}
                onChange={(e) => onNavigate(imageUriToPath(imageUri, { tab: activeTab, at: e.target.value }))}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2 py-1 font-mono text-xs text-slate-200"
              >
                <option value="">Latest</option>
                {Object.entries(activeDetail.stages).map(([st, target]) => (
                  <option key={st} value={`stage:${st}`}>
                    stage:{st} ({target})
                  </option>
                ))}
                {activeDetail.commits.map((c) => (
                  <option key={c.id} value={`commit:${c.id}`}>
                    commit:{c.id.slice(0, 12)} {c.message ? `- ${c.message}` : ""}
                  </option>
                ))}
              </select>
            </label>
          )}
        </div>

        {loading && !activeDetail && <p className="text-xs text-slate-400">Loading image manifest...</p>}

        {activeDetail && activeTab === "overview" && (
          <div className="grid gap-4 lg:grid-cols-2">
            <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <h2 className="text-sm font-semibold text-white">Identity &amp; Distribution</h2>
              <dl className="grid grid-cols-3 gap-y-2">
                <dt className="text-slate-400">Kind</dt>
                <dd className="col-span-2 font-mono text-slate-200">{activeDetail.image.kind}</dd>
                <dt className="text-slate-400">Source</dt>
                <dd className="col-span-2 font-mono text-slate-200">
                  {activeDetail.image.source.kind} ({activeDetail.image.source.ref})
                </dd>
                <dt className="text-slate-400">Digest</dt>
                <dd className="col-span-2">
                  {activeDetail.image.digest ? (
                    <CopyDigestButton value={activeDetail.image.digest} />
                  ) : (
                    <span className="text-slate-500">—</span>
                  )}
                </dd>
                {activeDetail.image.image_id && (
                  <>
                    <dt className="text-slate-400">Daemon ID</dt>
                    <dd className="col-span-2">
                      <CopyDigestButton value={activeDetail.image.image_id} />
                    </dd>
                  </>
                )}
                <dt className="text-slate-400">User</dt>
                <dd className="col-span-2 font-mono text-slate-200">{activeDetail.image.user}</dd>
                <dt className="text-slate-400">Attestation</dt>
                <dd className="col-span-2 font-mono text-slate-200">{activeDetail.image.attestation.kind}</dd>
                <dt className="text-slate-400">Pinned URI</dt>
                <dd className="col-span-2 break-all font-mono text-[11px] text-slate-300">{activeDetail.pinned}</dd>
              </dl>
            </section>

            <section className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
              <h2 className="text-sm font-semibold text-white">Lineage &amp; Admission</h2>
              <dl className="grid grid-cols-3 gap-y-2">
                <dt className="text-slate-400">Base Image</dt>
                <dd className="col-span-2">
                  {activeDetail.lineage.base_image ? (
                    <button
                      type="button"
                      onClick={() => onNavigate(imageUriToPath(activeDetail.lineage.base_image!))}
                      className="break-all text-left font-mono text-indigo-300 hover:underline"
                    >
                      {activeDetail.lineage.base_image}
                    </button>
                  ) : (
                    <span className="text-slate-500">—</span>
                  )}
                </dd>
                <dt className="text-slate-400">Source Code</dt>
                <dd className="col-span-2">
                  {activeDetail.lineage.source_code ? (
                    <button
                      type="button"
                      onClick={() => onNavigate(dataUriToPath(activeDetail.lineage.source_code!))}
                      className="break-all text-left font-mono text-indigo-300 hover:underline"
                    >
                      {activeDetail.lineage.source_code}
                    </button>
                  ) : (
                    <span className="text-slate-500">—</span>
                  )}
                </dd>
                <dt className="text-slate-400">Dockerfile</dt>
                <dd className="col-span-2 font-mono text-slate-200">{activeDetail.lineage.dockerfile || "—"}</dd>
                <dt className="text-slate-400">Admitted At</dt>
                <dd className="col-span-2 font-mono text-slate-300">{activeDetail.admission.admitted_at || "—"}</dd>
              </dl>
              <div className="pt-2">
                <p className="font-medium text-slate-300">Admission Checks</p>
                {!activeDetail.admission.checks || activeDetail.admission.checks.length === 0 ? (
                  <p className="mt-1 text-slate-500">No hook verdicts recorded.</p>
                ) : (
                  <ul className="mt-1.5 space-y-1">
                    {activeDetail.admission.checks.map((chk, idx) => (
                      <li
                        key={`${chk.hook}-${idx}`}
                        className="flex items-center justify-between rounded bg-slate-950 px-2.5 py-1.5"
                      >
                        <span className="font-mono text-slate-200">{chk.hook}</span>
                        <span className="rounded bg-emerald-950/70 px-1.5 py-0.5 text-[10px] font-medium text-emerald-300">
                          {chk.status}
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </div>
            </section>
          </div>
        )}

        {activeDetail && activeTab === "yaml" && (
          <pre className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-950 p-4 font-mono text-xs text-slate-200">
            {activeDetail.raw_yaml}
          </pre>
        )}

        {activeDetail && activeTab === "runs" && (
          <div className="space-y-4">
            <RunsTable
              title="Runs by Exact Image URI"
              subtitle="Runs whose run_created event references this cataloged image:// URI."
              runs={activeDetail.runs.exact_uri}
              onNavigate={onNavigate}
            />
            <RunsTable
              title="Runs by Digest Match"
              subtitle="Runs in the same org and env matching this image's @sha256: digest."
              runs={activeDetail.runs.image_digest}
              onNavigate={onNavigate}
            />
          </div>
        )}

        {activeDetail && activeTab === "permissions" && <PermissionsTable matrix={activeDetail.permissions} />}
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold text-white">Container Images</h1>
          <p className="mt-1 text-xs text-slate-400">
            First-class cataloged <span className="font-mono text-slate-300">image://</span> artifacts with digest pins,
            stage pointers, admission verdicts, and linked runs.
          </p>
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <select
          aria-label="Filter by origin"
          value={originFilter}
          onChange={(e) => updateListFilters({ origin: e.target.value })}
          className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200"
        >
          <option value="">All origins</option>
          <option value="own">Own</option>
          <option value="ext">External</option>
        </select>
        <select
          aria-label="Filter by kind"
          value={kindFilter}
          onChange={(e) => updateListFilters({ kind: e.target.value })}
          className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200"
        >
          <option value="">All kinds</option>
          {IMAGE_KINDS.map((k) => (
            <option key={k} value={k}>
              {k}
            </option>
          ))}
        </select>
        <select
          aria-label="Filter by source"
          value={sourceKindFilter}
          onChange={(e) => updateListFilters({ sourceKind: e.target.value })}
          className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200"
        >
          <option value="">All sources</option>
          <option value="registry">registry</option>
          <option value="local_daemon">local_daemon</option>
        </select>
        <input
          type="text"
          value={envFilter}
          onChange={(e) => updateListFilters({ env: e.target.value })}
          placeholder="env (dev, staging, prod)"
          className="w-44 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200 placeholder-slate-500"
        />
      </div>

      {error && (
        <div className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-xs text-rose-200">{error}</div>
      )}

      {loading && !listData && <p className="text-xs text-slate-400">Loading cataloged images...</p>}

      {listData && (
        <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
                <th className="px-4 py-3">Image URI</th>
                <th className="px-3 py-3">Origin</th>
                <th className="px-3 py-3">Kind</th>
                <th className="px-3 py-3">Source</th>
                <th className="px-3 py-3">Digest / ID</th>
                <th className="px-3 py-3">Attestation</th>
                <th className="px-3 py-3">Stages</th>
                <th className="px-3 py-3 text-right">Runs</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {listData.images.length === 0 ? (
                <tr>
                  <td colSpan={8} className="px-4 py-6 text-center text-slate-500">
                    No cataloged images found. Register one with <span className="font-mono">provr images register</span>.
                  </td>
                </tr>
              ) : (
                listData.images.map((img) => (
                  <tr key={img.uri} className="hover:bg-slate-800/40">
                    <td className="px-4 py-3">
                      <button
                        type="button"
                        onClick={() => onNavigate(imageUriToPath(img.uri))}
                        className="font-mono text-indigo-300 hover:underline"
                      >
                        {img.uri}
                      </button>
                      {img.error && <p className="mt-0.5 text-[11px] text-rose-400">{img.error}</p>}
                    </td>
                    <td className="px-3 py-3">
                      <OriginBadge origin={img.origin} />
                    </td>
                    <td className="px-3 py-3 font-mono text-slate-300">{img.kind || "—"}</td>
                    <td className="px-3 py-3 font-mono text-slate-300">{img.source?.kind || "—"}</td>
                    <td className="px-3 py-3">
                      {img.digest || img.image_id ? (
                        <CopyDigestButton value={(img.digest || img.image_id)!} />
                      ) : (
                        <span className="text-slate-500">—</span>
                      )}
                    </td>
                    <td className="px-3 py-3 font-mono text-slate-300">{img.attestation?.kind || "—"}</td>
                    <td className="px-3 py-3">
                      <StageBadges stages={img.stages || {}} />
                    </td>
                    <td className="px-3 py-3 text-right font-mono text-slate-300">{img.run_count}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
