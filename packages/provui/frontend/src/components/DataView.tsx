import { useCallback, useEffect, useState } from "react";
import {
  ApiError,
  branchCatalogUri,
  catCatalogUri,
  commitCatalogUri,
  createCatalogElement,
  deleteCatalogElement,
  fetchCatalogItems,
  listCatalogUri,
  mergeCatalogUri,
  resolveCatalogUri,
  statCatalogUri,
} from "../api";
import type {
  CatalogCatResponse,
  CatalogItemsResponse,
  CatalogLsResponse,
  CatalogResolveResponse,
  CatalogStatResponse,
} from "../types";
import { dataListPath, dataUriToPath, runPath, safeDecode } from "../urlState";
import { ElementInspector } from "./ElementInspector";
import { HelpTip } from "./HelpTip";

interface DataViewProps {
  dataUri: string | null;
  initialSubTab?: string;
  schemeFilter?: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

type DataSubTab = "overview" | "lineage" | "permissions" | "implementation";
const SELECTOR_KINDS = ["", "branch", "commit", "version", "stage", "ts"] as const;

function normalizeDataSubTab(raw?: string): DataSubTab {
  if (raw === "lineage" || raw === "permissions" || raw === "implementation") return raw;
  return "overview";
}

function joinUri(currentUri: string, childName: string): string {
  const idx = currentUri.indexOf("?at=");
  const rawBase = idx >= 0 ? currentUri.slice(0, idx) : currentUri;
  const query = idx >= 0 ? currentUri.slice(idx) : "";
  const encodedChild = encodeURIComponent(childName);
  if (rawBase.endsWith(":///") || rawBase.endsWith("://")) {
    return `${rawBase}${encodedChild}${query}`;
  }
  return `${rawBase.replace(/\/$/, "")}/${encodedChild}${query}`;
}

function parentUriOf(currentUri: string, rootUris: readonly string[]): string | null {
  const idx = currentUri.indexOf("?at=");
  const base = (idx >= 0 ? currentUri.slice(0, idx) : currentUri).replace(/\/$/, "");
  const query = idx >= 0 ? currentUri.slice(idx) : "";
  if (rootUris.some((root) => base === root.replace(/\/$/, ""))) return null;
  const sep = base.indexOf("://");
  if (sep < 0) return null;
  const rawRest = base.slice(sep + 3);
  const isRooted = rawRest.startsWith("/");
  const rest = isRooted ? rawRest.slice(1) : rawRest;
  const lastSlash = rest.lastIndexOf("/");
  if (lastSlash <= 0) return null;
  const parentBase = `${base.slice(0, sep + 3)}${isRooted ? "/" : ""}${rest.slice(0, lastSlash)}`;
  if (
    rootUris.length > 0 &&
    !rootUris.some((root) => {
      const cleanRoot = root.replace(/\/$/, "");
      return parentBase === cleanRoot || parentBase.startsWith(`${cleanRoot}/`);
    })
  ) {
    return null;
  }
  return `${parentBase}${query}`;
}

function displayPath(uri: string): string {
  const base = uri.split("?at=", 1)[0];
  const sep = base.indexOf("://");
  const raw = sep >= 0 ? base.slice(sep + 3) : base;
  return raw.split("/").map(safeDecode).join("/");
}

function shortName(uri: string): string {
  const segs = displayPath(uri).split("/").filter(Boolean);
  return segs[segs.length - 1] || uri;
}

export function DataView({
  dataUri,
  initialSubTab = "overview",
  schemeFilter = "",
  searchQuery,
  onNavigate,
  onAuthExpired,
}: DataViewProps) {
  const [itemsData, setItemsData] = useState<CatalogItemsResponse | null>(null);
  const [itemsLoading, setItemsLoading] = useState(false);
  const [copiedUri, setCopiedUri] = useState<string | null>(null);
  const [subTab, setSubTab] = useState<DataSubTab>(() => normalizeDataSubTab(initialSubTab));
  const [resolved, setResolved] = useState<CatalogResolveResponse | null>(null);
  const [listing, setListing] = useState<CatalogLsResponse | null>(null);
  const [statInfo, setStatInfo] = useState<CatalogStatResponse | null>(null);
  const [catInfo, setCatInfo] = useState<CatalogCatResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  // Implementation tab actions
  const [selKind, setSelKind] = useState("");
  const [selVal, setSelVal] = useState("");

  useEffect(() => {
    setSelKind("");
    setSelVal("");
  }, [dataUri]);
  const [putPath, setPutPath] = useState("");
  const [putContent, setPutContent] = useState("");
  const [commitMsg, setCommitMsg] = useState("");
  const [branchUri, setBranchUri] = useState("");
  const [branchSource, setBranchSource] = useState("main");
  const [mergeSource, setMergeSource] = useState("");
  const [mergeMsg, setMergeMsg] = useState("");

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

  const loadItems = useCallback(() => {
    setItemsLoading(true);
    setError(null);
    fetchCatalogItems()
      .then(setItemsData)
      .catch(handleApiError)
      .finally(() => setItemsLoading(false));
  }, [handleApiError]);

  useEffect(() => {
    loadItems();
  }, [loadItems]);

  const inspectUri = useCallback(
    async (uri: string) => {
      setError(null);
      setNotice(null);
      setListing(null);
      setStatInfo(null);
      setCatInfo(null);
      try {
        const res = await resolveCatalogUri(uri, true);
        setResolved(res);
      } catch (err) {
        setResolved(null);
        handleApiError(err);
        return;
      }
      try {
        const st = await statCatalogUri(uri);
        setStatInfo(st);
        if (st.kind === "folder") {
          setListing(await listCatalogUri(uri));
        } else {
          setCatInfo(await catCatalogUri(uri));
        }
      } catch (err) {
        handleApiError(err);
      }
    },
    [handleApiError],
  );

  useEffect(() => {
    setSubTab(normalizeDataSubTab(initialSubTab));
  }, [initialSubTab]);

  useEffect(() => {
    setPutPath("");
    if (dataUri) {
      void inspectUri(dataUri);
    } else {
      setResolved(null);
      setListing(null);
      setStatInfo(null);
      setCatInfo(null);
    }
  }, [dataUri, inspectUri]);

  async function handlePutObject(e: React.FormEvent) {
    e.preventDefault();
    const target = putPath.trim() || (statInfo?.kind === "file" && dataUri ? dataUri : "");
    if (!target) {
      setError("Enter a target URI before writing an object.");
      return;
    }
    setError(null);
    setNotice(null);
    try {
      const out = await createCatalogElement({ kind: "object", uri: target, content: putContent });
      setNotice(`Wrote ${shortName(target)} (${String(out.size ?? 0)} bytes).`);
      setPutContent("");
      loadItems();
      if (dataUri) await inspectUri(dataUri);
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleDeleteObject() {
    if (!dataUri) return;
    setError(null);
    try {
      await deleteCatalogElement({ kind: "object", uri: dataUri, dryRun: false });
      setNotice(`Deleted ${shortName(dataUri)}.`);
      setCatInfo(null);
      setStatInfo(null);
      loadItems();
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleCommit(e: React.FormEvent) {
    e.preventDefault();
    if (!dataUri || !commitMsg.trim()) return;
    setError(null);
    try {
      const res = await commitCatalogUri({ uri: dataUri, message: commitMsg.trim() });
      setNotice(`Committed: ${res.pinned}`);
      setCommitMsg("");
      await inspectUri(dataUri);
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleBranch(e: React.FormEvent) {
    e.preventDefault();
    if (!branchUri.trim() || !branchSource.trim()) return;
    setError(null);
    try {
      const res = await branchCatalogUri({ uri: branchUri.trim(), source: branchSource.trim() });
      setNotice(`Created branch: ${res.physical}`);
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleMerge(e: React.FormEvent) {
    e.preventDefault();
    if (!dataUri || !mergeSource.trim()) return;
    setError(null);
    try {
      const res = await mergeCatalogUri({ uri: dataUri, source: mergeSource.trim(), message: mergeMsg.trim() });
      setNotice(`Merged into ${res.pinned}`);
      setMergeSource("");
      setMergeMsg("");
      await inspectUri(dataUri);
    } catch (err) {
      handleApiError(err);
    }
  }

  function applySelector() {
    if (!dataUri) return;
    const base = dataUri.split("?at=", 1)[0];
    const next = selKind && selVal.trim() ? `${base}?at=${selKind}:${selVal.trim()}` : base;
    onNavigate(dataUriToPath(next, subTab));
  }

  function copyUri(uri: string) {
    if (navigator.clipboard) {
      void navigator.clipboard.writeText(uri).then(() => {
        setCopiedUri(uri);
        window.setTimeout(() => setCopiedUri((cur) => (cur === uri ? null : cur)), 1500);
      });
    }
  }

  // Focus Data on data/files/code/rubric/asset schemes; typed manifests (model, agent, profile) live in Registries.
  const REGISTRY_ONLY_SCHEMES = new Set(["model", "agent", "profile", "experiment", "run", "project", "app"]);
  const q = searchQuery.trim().toLowerCase();
  const activeScheme = schemeFilter.trim().toLowerCase();
  const availableSchemes = Array.from(
    new Set(
      (itemsData?.items ?? [])
        .map((it) => it.scheme)
        .filter((s) => s && !REGISTRY_ONLY_SCHEMES.has(s))
        .concat((itemsData?.schemes ?? []).filter((s) => s && !REGISTRY_ONLY_SCHEMES.has(s))),
    ),
  ).sort();
  const domainItems = (itemsData?.items ?? []).filter((item) => {
    if (REGISTRY_ONLY_SCHEMES.has(item.scheme)) return false;
    if (activeScheme && item.scheme !== activeScheme) return false;
    if (!q) return true;
    return (
      item.uri.toLowerCase().includes(q) ||
      item.name.toLowerCase().includes(q) ||
      displayPath(item.uri).toLowerCase().includes(q)
    );
  });

  const rootUris = (itemsData?.roots ?? []).map((r) => r.uri);
  const parentUri = dataUri ? parentUriOf(dataUri, rootUris) : null;
  const isFixedSelector = Boolean(dataUri && /\?at=(commit|version|ts|tag):/.test(dataUri));

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Catalog Data &amp; Assets</p>
          <h1 className="mt-1 break-all text-2xl font-semibold text-white">
            {dataUri ? (
              <span className="font-mono text-lg sm:text-xl">{dataUri}</span>
            ) : (
              `Catalog Data (${domainItems.length})`
            )}
            <HelpTip
              title="Catalog Data & Assets"
              body="Browse logical data://, files://, prompt://, skill://, answer://, and rubric:// URIs resolved through provcat stores (S3, lakeFS, or rooted LocalStore .provcat/ commits). Typed YAML manifests live under Models, Agents, and Profiles."
              uri="data://org/domain/env/<path>"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            {dataUri
              ? `${shortName(dataUri)} — logical catalog URI (physical store URI lives under Implementation and Systems).`
              : "Browse datasets, files, prompts, skills, and answers by logical URI (data://, files://, prompt://, skill://, answer://). Models, Agents, and Profiles have dedicated Registry views."}
          </p>
        </div>

        <div className="flex items-center gap-2">
          {dataUri && (
            <button
              type="button"
              onClick={() => copyUri(dataUri)}
              className="rounded-lg border border-indigo-700/70 bg-indigo-950/50 px-3 py-1.5 text-xs text-indigo-200 hover:bg-indigo-900"
            >
              {copiedUri === dataUri ? "Copied URI" : "Copy URI"}
            </button>
          )}
          {parentUri && (
            <button
              type="button"
              onClick={() => onNavigate(dataUriToPath(parentUri))}
              className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-200 hover:border-indigo-500"
            >
              &uarr; Up
            </button>
          )}
          <button
            type="button"
            onClick={loadItems}
            className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-300 hover:border-slate-500"
          >
            Refresh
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

      {/* DATA INDEX (/data) — Catalog-URI-first with scheme filter chips */}
      {!dataUri && (
        <div className="space-y-4">
          {availableSchemes.length > 0 && (
            <div className="flex flex-wrap items-center gap-1.5 text-xs">
              <button
                type="button"
                onClick={() => onNavigate(dataListPath())}
                className={`rounded-lg px-3 py-1 font-medium transition ${
                  !activeScheme
                    ? "bg-indigo-600 text-white"
                    : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                }`}
              >
                All schemes
              </button>
              {availableSchemes.map((sch) => (
                <button
                  key={sch}
                  type="button"
                  onClick={() => onNavigate(dataListPath(sch))}
                  className={`rounded-lg px-3 py-1 font-mono transition ${
                    activeScheme === sch
                      ? "bg-indigo-600 text-white"
                      : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                  }`}
                >
                  {sch}://
                </button>
              ))}
            </div>
          )}

          <div className="grid gap-3 md:grid-cols-2 lg:grid-cols-3">
            {itemsLoading && !itemsData && <p className="text-xs text-slate-400">Loading catalog items...</p>}
            {domainItems.map((item) => (
              <div
                key={item.uri}
                className="flex flex-col justify-between rounded-xl border border-slate-800 bg-slate-900 p-4 text-left transition hover:border-indigo-500/70"
              >
                <div>
                  <div className="flex items-center justify-between gap-2">
                    <span className="rounded bg-indigo-950/80 px-2 py-0.5 font-mono text-[11px] font-medium text-indigo-300">
                      {item.scheme}://
                    </span>
                    <div className="flex items-center gap-1.5">
                      <span className="shrink-0 rounded bg-slate-800 px-2 py-0.5 text-[11px] text-slate-300">
                        {item.kind}
                      </span>
                      <button
                        type="button"
                        onClick={() => copyUri(item.uri)}
                        className="rounded border border-slate-700 px-1.5 py-0.5 text-[10px] text-slate-300 hover:border-indigo-500 hover:text-white"
                      >
                        {copiedUri === item.uri ? "Copied" : "Copy"}
                      </button>
                    </div>
                  </div>
                  <button
                    type="button"
                    onClick={() => onNavigate(dataUriToPath(item.uri))}
                    className="mt-2 block w-full break-all text-left font-mono text-xs font-semibold text-white hover:text-indigo-300"
                  >
                    {item.uri}
                    {item.kind === "folder" ? "/" : ""}
                  </button>
                  <p className="mt-1 truncate text-xs text-slate-400">{item.name}</p>
                </div>
                <div className="mt-3 flex flex-wrap items-center gap-1.5 text-[11px] text-slate-500">
                  {item.size !== null && <span>{item.size} B</span>}
                  {item.stages.map((st) => (
                    <span key={st} className="rounded bg-emerald-950/80 px-1.5 py-0.5 font-mono text-emerald-300">
                      stage:{st}
                    </span>
                  ))}
                </div>
              </div>
            ))}
            {!itemsLoading && domainItems.length === 0 && (
              <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400 md:col-span-2 lg:col-span-3">
                No catalog items match this filter. Run <span className="font-mono text-slate-200">provu seed-demo</span>{" "}
                or inspect raw storage in{" "}
                <button
                  type="button"
                  onClick={() => onNavigate("/systems")}
                  className="text-indigo-400 hover:underline"
                >
                  Systems
                </button>
                .
              </div>
            )}
          </div>
        </div>
      )}

      {/* DATASET / FOLDER DETAIL (/data/{scheme}/{path...}) */}
      {dataUri && (
        <div className="space-y-5">
          <div className="flex flex-wrap gap-2 border-b border-slate-800 pb-3">
            {(
              [
                ["overview", "Overview & Preview"],
                ["lineage", "Lineage & Runs"],
                ["permissions", "Permissions"],
                ["implementation", "Implementation"],
              ] as const
            ).map(([id, label]) => (
              <button
                key={id}
                type="button"
                onClick={() => {
                  setSubTab(id);
                  onNavigate(dataUriToPath(dataUri, id));
                }}
                className={`rounded-lg px-3.5 py-1.5 text-xs font-medium transition ${
                  subTab === id
                    ? "bg-indigo-600 text-white"
                    : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
                }`}
              >
                {label}
              </button>
            ))}
          </div>

          {subTab === "overview" && (
            <div className="space-y-5">
              {listing && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">Contents ({listing.entries.length})</h2>
                  <div className="mt-3 overflow-x-auto">
                    <table className="w-full text-left text-xs">
                      <thead>
                        <tr className="border-b border-slate-800 text-slate-400">
                          <th className="py-2 pr-3 font-medium">Catalog URI</th>
                          <th className="px-2 py-2 font-medium">Kind</th>
                          <th className="px-2 py-2 font-medium">Size</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-800/70">
                        {listing.entries.map((entry) => {
                          const childUri = joinUri(dataUri, entry.name);
                          return (
                            <tr key={entry.uri}>
                              <td className="break-all py-2 pr-3 font-mono">
                                <button
                                  type="button"
                                  onClick={() => onNavigate(dataUriToPath(childUri))}
                                  className="text-left text-indigo-300 hover:underline"
                                >
                                  {childUri}
                                  {entry.kind === "folder" ? "/" : ""}
                                </button>
                              </td>
                              <td className="px-2 py-2 text-slate-300">{entry.kind}</td>
                              <td className="px-2 py-2 font-mono text-slate-300">
                                {entry.size !== null ? `${entry.size} B` : "—"}
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                </section>
              )}

              {catInfo && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-sm font-semibold text-white">
                      Preview ({catInfo.bytes_read} bytes{catInfo.truncated ? ", truncated" : ""})
                    </h2>
                    <span className="font-mono text-[11px] text-slate-400">
                      sha256: {catInfo.sample_sha256.slice(0, 16)}
                    </span>
                  </div>
                  <pre className="mt-3 max-h-96 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-4 font-mono text-xs text-slate-200">
                    {catInfo.is_text ? catInfo.text : `[binary base64]\n${catInfo.content_b64 ?? ""}`}
                  </pre>
                </section>
              )}

              {statInfo && statInfo.commits.length > 0 && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">Version History ({statInfo.commits.length})</h2>
                  <div className="mt-3 space-y-2 text-xs">
                    {statInfo.commits.map((c) => (
                      <div
                        key={c.id}
                        className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                      >
                        <div>
                          <button
                            type="button"
                            onClick={() =>
                              onNavigate(dataUriToPath(`${dataUri.split("?at=", 1)[0]}?at=commit:${c.id}`))
                            }
                            className="font-mono font-semibold text-indigo-300 hover:underline"
                          >
                            {c.id.slice(0, 12)}
                          </button>
                          <span className="ml-2 text-slate-200">{c.message || "(no message)"}</span>
                        </div>
                        <span className="font-mono text-[11px] text-slate-400">{c.time}</span>
                      </div>
                    ))}
                  </div>
                </section>
              )}
            </div>
          )}

          {(subTab === "lineage" || subTab === "permissions") && (
            <ElementInspector
              resource={dataUri}
              kind="uri"
              showLineage={subTab === "lineage"}
              initialTab={subTab === "lineage" ? "lineage" : "permissions"}
              hideTabs={true}
              onAuthExpired={onAuthExpired}
              onOpenRun={(rid) => onNavigate(runPath(rid))}
            />
          )}

          {subTab === "implementation" && (
            <div className="space-y-5 text-xs">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">Selector &amp; Resolution Details</h2>
                <div className="mt-3 flex flex-wrap gap-2">
                  <select
                    aria-label="Selector type"
                    value={selKind}
                    onChange={(e) => setSelKind(e.target.value)}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white"
                  >
                    {SELECTOR_KINDS.map((k) => (
                      <option key={k} value={k}>
                        {k ? `?at=${k}:` : "Latest"}
                      </option>
                    ))}
                  </select>
                  {selKind && (
                    <input
                      value={selVal}
                      onChange={(e) => setSelVal(e.target.value)}
                      placeholder="selector value"
                      className="w-44 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-white"
                    />
                  )}
                  <button
                    type="button"
                    onClick={applySelector}
                    className="rounded-lg bg-indigo-600 px-3 py-1.5 font-medium text-white hover:bg-indigo-500"
                  >
                    Apply Selector
                  </button>
                </div>

                {resolved && (
                  <div className="mt-4 space-y-2 border-t border-slate-800 pt-4 font-mono">
                    <p>
                      <span className="text-slate-400">Store: </span>
                      <span className="text-white">
                        {resolved.store} ({resolved.driver})
                      </span>
                    </p>
                    <p className="break-all">
                      <span className="text-slate-400">Logical URI: </span>
                      <span className="text-slate-200">{resolved.logical}</span>
                    </p>
                    <p className="break-all">
                      <span className="text-slate-400">Physical URI: </span>
                      <span className="text-emerald-300">{resolved.physical}</span>
                    </p>
                    <p className="break-all">
                      <span className="text-slate-400">Pinned URI: </span>
                      <span className="text-indigo-300">
                        {resolved.pinned ?? (resolved.pin_error ? `(${resolved.pin_error})` : "—")}
                      </span>
                    </p>
                    {resolved.via.length > 0 && (
                      <ol className="mt-2 list-inside list-decimal space-y-1 rounded-lg bg-slate-950/80 p-3 text-[11px] text-slate-300">
                        {resolved.via.map((step, i) => (
                          <li key={i}>{step}</li>
                        ))}
                      </ol>
                    )}
                  </div>
                )}
              </section>

              {resolved && !resolved.read_only && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">
                    Storage Write &amp; Version Actions
                    <HelpTip
                      title="Immutable Pins & Commits"
                      body="Pinned URIs (?at=commit:, ?at=version:, ?at=tag:, ?at=ts:) are immutable. Clear the selector to write or commit a new snapshot."
                      docPath="provcat-features.html"
                    />
                  </h2>
                  {isFixedSelector && (
                    <p className="mt-2 rounded-lg border border-amber-800/70 bg-amber-950/40 px-3 py-2 text-amber-200">
                      Viewing an immutable pinned selector. Clear the selector to write or commit new files.
                    </p>
                  )}
                  <div className="mt-3 grid gap-4 md:grid-cols-2">
                    <form
                      onSubmit={(e) => void handlePutObject(e)}
                      className="space-y-2 rounded-lg border border-slate-800 bg-slate-950/60 p-4"
                    >
                      <p className="font-semibold text-slate-300">Write Text Object</p>
                      <input
                        disabled={isFixedSelector}
                        value={putPath}
                        onChange={(e) => setPutPath(e.target.value)}
                        placeholder={
                          statInfo?.kind === "file" ? dataUri : `${dataUri.replace(/\/$/, "")}/file.txt`
                        }
                        className="w-full rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white disabled:opacity-50"
                      />
                      <textarea
                        rows={3}
                        disabled={isFixedSelector}
                        value={putContent}
                        onChange={(e) => setPutContent(e.target.value)}
                        placeholder="File contents..."
                        className="w-full rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white disabled:opacity-50"
                      />
                      <div className="flex gap-2">
                        <button
                          type="submit"
                          disabled={isFixedSelector}
                          className="rounded bg-indigo-600 px-3 py-1.5 font-medium text-white hover:bg-indigo-500 disabled:opacity-40"
                        >
                          Write Object
                        </button>
                        {statInfo?.kind === "file" && (
                          <button
                            type="button"
                            disabled={isFixedSelector}
                            onClick={() => void handleDeleteObject()}
                            className="rounded border border-rose-800 px-3 py-1.5 font-medium text-rose-300 hover:bg-rose-950 disabled:opacity-50"
                          >
                            Delete File
                          </button>
                        )}
                      </div>
                    </form>

                    <div className="space-y-3 rounded-lg border border-slate-800 bg-slate-950/60 p-4">
                      {resolved.supports_commits && (
                        <form onSubmit={(e) => void handleCommit(e)} className="flex gap-2">
                          <input
                            required
                            disabled={isFixedSelector || statInfo?.kind === "file"}
                            value={commitMsg}
                            onChange={(e) => setCommitMsg(e.target.value)}
                            placeholder="Commit message for current folder..."
                            className="flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-white disabled:opacity-50"
                          />
                          <button
                            type="submit"
                            disabled={isFixedSelector || statInfo?.kind === "file"}
                            className="rounded bg-emerald-700 px-3 py-1.5 font-medium text-white hover:bg-emerald-600 disabled:opacity-50"
                          >
                            Commit
                          </button>
                        </form>
                      )}
                      {resolved.supports_branches && (
                        <form onSubmit={(e) => void handleBranch(e)} className="flex flex-wrap gap-2">
                          <input
                            required
                            value={branchUri}
                            onChange={(e) => setBranchUri(e.target.value)}
                            placeholder="New branch URI"
                            className="min-w-36 flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                          />
                          <input
                            required
                            value={branchSource}
                            onChange={(e) => setBranchSource(e.target.value)}
                            placeholder="Source ref"
                            className="w-28 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                          />
                          <button
                            type="submit"
                            className="rounded border border-slate-600 px-3 py-1.5 text-slate-200 hover:border-indigo-400"
                          >
                            Branch
                          </button>
                        </form>
                      )}
                      {resolved.supports_merges && (
                        <form onSubmit={(e) => void handleMerge(e)} className="flex flex-wrap gap-2">
                          <input
                            required
                            value={mergeSource}
                            onChange={(e) => setMergeSource(e.target.value)}
                            placeholder="Source branch"
                            className="w-32 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-white"
                          />
                          <input
                            value={mergeMsg}
                            onChange={(e) => setMergeMsg(e.target.value)}
                            placeholder="Merge message"
                            className="min-w-28 flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-white"
                          />
                          <button
                            type="submit"
                            disabled={isFixedSelector}
                            className="rounded border border-indigo-700 px-3 py-1.5 text-indigo-300 hover:bg-indigo-950 disabled:opacity-50"
                          >
                            Merge
                          </button>
                        </form>
                      )}
                    </div>
                  </div>
                </section>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
