import { useCallback, useEffect, useState } from "react";
import {
  ApiError,
  createCatalogElement,
  deleteCatalogElement,
  fetchCatalogConfig,
  fetchCatalogItems,
  resolveCatalogUri,
} from "../api";
import type { CatalogConfigResponse, CatalogDataItem, CatalogResolveResponse, DeleteElementResponse } from "../types";
import { appUriToPath, dataUriToPath, expUriToPath, systemsPath, userAppUriToPath } from "../urlState";
import { ElementInspector } from "./ElementInspector";
import { HelpTip } from "./HelpTip";

type SystemsTab = "all" | "stores" | "schemes" | "entries" | "stages" | "files" | "policies";

const SYSTEMS_TABS: readonly { id: SystemsTab; label: string }[] = [
  { id: "all", label: "Overview" },
  { id: "stores", label: "Stores" },
  { id: "schemes", label: "Schemes" },
  { id: "entries", label: "Entries" },
  { id: "stages", label: "Stages" },
  { id: "files", label: "Files & Resolver" },
  { id: "policies", label: "Policies" },
];

function normalizeSystemsTab(raw?: string): SystemsTab {
  if (
    raw === "stores" ||
    raw === "schemes" ||
    raw === "entries" ||
    raw === "stages" ||
    raw === "files" ||
    raw === "policies"
  ) {
    return raw;
  }
  return "all";
}

interface SystemsViewProps {
  initialTab?: string;
  searchQuery: string;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
}

function formatBackendLabel(backend?: string, location?: string): string {
  if (backend === "etcd") return `etcd (${location ?? "cluster"})`;
  if (backend === "yaml") return "catalog config";
  return "default catalog";
}

export function SystemsView({ initialTab = "all", searchQuery, onNavigate, onAuthExpired }: SystemsViewProps) {
  const [activeTab, setActiveTab] = useState<SystemsTab>(() => normalizeSystemsTab(initialTab));
  const [tenantFilter, setTenantFilter] = useState("");
  const [config, setConfig] = useState<CatalogConfigResponse | null>(null);
  const [fileItems, setFileItems] = useState<CatalogDataItem[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [selectedEl, setSelectedEl] = useState<{
    resource: string;
    kind: "store" | "scheme" | "entry" | "stage";
  } | null>(null);

  // Raw URI resolver (for files:// and physical/logical debugging)
  const [rawUriInput, setRawUriInput] = useState("");
  const [resolved, setResolved] = useState<CatalogResolveResponse | null>(null);

  // Add config element form
  const [addKind, setAddKind] = useState<"entry" | "stage" | "scheme" | "store">("entry");
  const [addKey, setAddKey] = useState("");
  const [addStageName, setAddStageName] = useState("prod");
  const [addTarget, setAddTarget] = useState("");
  const [addRef, setAddRef] = useState("");
  const [addParts, setAddParts] = useState("org,domain,env");
  const [addDriver, setAddDriver] = useState("s3");
  const [addTenant, setAddTenant] = useState("");

  const [deletePreview, setDeletePreview] = useState<{
    kind: "entry" | "stage" | "scheme" | "store";
    uri: string;
    stage?: string;
    tenant?: string | null;
    preview: DeleteElementResponse;
  } | null>(null);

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

  const loadConfig = useCallback(() => {
    setError(null);
    fetchCatalogConfig(tenantFilter || undefined)
      .then(setConfig)
      .catch(handleApiError);
  }, [tenantFilter, handleApiError]);

  useEffect(() => {
    setActiveTab(normalizeSystemsTab(initialTab));
    setSelectedEl(null);
  }, [initialTab]);

  useEffect(() => {
    loadConfig();
  }, [loadConfig]);

  useEffect(() => {
    if (activeTab !== "files") return;
    let alive = true;
    fetchCatalogItems()
      .then((res) => {
        if (alive) setFileItems((res.items ?? []).filter((item) => item.scheme === "files"));
      })
      .catch((err) => {
        if (alive) handleApiError(err);
      });
    return () => {
      alive = false;
    };
  }, [activeTab, handleApiError]);

  async function handleResolveRaw(e: React.FormEvent) {
    e.preventDefault();
    const target = rawUriInput.trim();
    if (!target) return;
    setError(null);
    try {
      setResolved(await resolveCatalogUri(target, true));
    } catch (err) {
      setResolved(null);
      handleApiError(err);
    }
  }

  async function handleAddElement(e: React.FormEvent) {
    e.preventDefault();
    setError(null);
    setNotice(null);
    try {
      let payload: Record<string, unknown>;
      if (addKind === "entry") {
        payload = {
          kind: "entry",
          prefix: addKey.trim(),
          target: addTarget.trim(),
          ref: addRef.trim() || null,
          tenant: addTenant.trim() || null,
        };
      } else if (addKind === "stage") {
        payload = {
          kind: "stage",
          uri: addKey.trim(),
          stage: addStageName.trim(),
          target: addTarget.trim(),
          tenant: addTenant.trim() || null,
        };
      } else if (addKind === "scheme") {
        payload = {
          kind: "scheme",
          name: addKey.trim(),
          parts: addParts
            .split(",")
            .map((p) => p.trim())
            .filter(Boolean),
          target: addTarget.trim(),
          ref: addRef.trim() || null,
        };
      } else {
        payload = {
          kind: "store",
          name: addKey.trim(),
          driver: addDriver.trim(),
          options: addTarget.trim() ? { endpoint_url: addTarget.trim() } : {},
          tenant: addTenant.trim() || null,
        };
      }
      await createCatalogElement(payload);
      setNotice(`Saved ${addKind} ${addKey.trim()}.`);
      setAddKey("");
      setAddTarget("");
      loadConfig();
    } catch (err) {
      handleApiError(err);
    }
  }

  async function requestDeletePreview(
    kind: "entry" | "stage" | "scheme" | "store",
    uri: string,
    stage?: string,
    tenant?: string | null,
  ) {
    setError(null);
    try {
      const preview = await deleteCatalogElement({ kind, uri, stage, tenant, dryRun: true });
      setDeletePreview({ kind, uri, stage, tenant, preview });
    } catch (err) {
      handleApiError(err);
    }
  }

  async function confirmDelete() {
    if (!deletePreview) return;
    try {
      await deleteCatalogElement({
        kind: deletePreview.kind,
        uri: deletePreview.uri,
        stage: deletePreview.stage,
        tenant: deletePreview.tenant,
        dryRun: false,
      });
      setNotice(`Deleted ${deletePreview.kind} ${deletePreview.uri}.`);
      setDeletePreview(null);
      loadConfig();
    } catch (err) {
      handleApiError(err);
    }
  }

  const q = searchQuery.trim().toLowerCase();

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Systems &amp; Implementation</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Catalog Configuration &amp; Storage
            <HelpTip
              title="Systems & Catalog Configuration"
              body="Inspect and edit provcat stores (S3, lakeFS, GCS, Azure, GitHub, Hugging Face, and rooted LocalStore .provcat/ commits), URI schemes, explicit entries, stage pointers, and governance hooks."
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Backend: <span className="font-mono text-slate-300">{formatBackendLabel(config?.backend, config?.location)}</span>{" "}
            &middot; {config?.writable ? "writable" : "read-only"}
          </p>
        </div>

        {config && config.tenants.length > 0 && (
          <label className="flex items-center gap-2 text-xs text-slate-400">
            <span>Tenant view</span>
            <select
              value={tenantFilter}
              onChange={(e) => setTenantFilter(e.target.value)}
              className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-white"
            >
              <option value="">Admin (all tenants)</option>
              {config.tenants.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
          </label>
        )}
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

      {/* Deep-linked Systems section tabs */}
      <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
        {SYSTEMS_TABS.map((t) => (
          <button
            key={t.id}
            role="tab"
            aria-selected={activeTab === t.id}
            type="button"
            onClick={() => {
              setActiveTab(t.id);
              onNavigate(systemsPath(t.id));
            }}
            className={`rounded-lg px-3.5 py-1.5 font-medium transition ${
              activeTab === t.id
                ? "bg-indigo-600 text-white"
                : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {/* Raw URI Resolver / Inspector */}
      {(activeTab === "all" || activeTab === "files") && (
      <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
        <h2 className="text-sm font-semibold text-white">
          Raw URI Resolver (including files:// &amp; physical stores)
          <HelpTip
            title="Logical-to-Physical URI Resolver"
            body="Enter any logical URI (data://, files://, experiment://, run://, project://, app://) to see its resolved physical store URI, pinned version/commit, and storage driver."
            docPath="nouns-and-uris.html"
          />
        </h2>
        <form onSubmit={(e) => void handleResolveRaw(e)} className="mt-3 flex flex-wrap gap-2">
          <input
            value={rawUriInput}
            onChange={(e) => setRawUriInput(e.target.value)}
            placeholder="data://acme/demo/dev/reports/revenue-q4.txt or files://..."
            className="min-w-64 flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
          />
          <button type="submit" className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500">
            Resolve
          </button>
          {rawUriInput.trim() && rawUriInput.includes("://") && (
            <button
              type="button"
              onClick={() => {
                const target = rawUriInput.trim();
                if (target.startsWith("project://")) {
                  onNavigate(appUriToPath(target));
                } else if (target.startsWith("app://")) {
                  onNavigate(userAppUriToPath(target));
                } else if (target.startsWith("experiment://")) {
                  onNavigate(expUriToPath(target));
                } else {
                  onNavigate(dataUriToPath(target));
                }
              }}
              className="rounded-lg border border-slate-700 px-3 py-2 text-slate-200 hover:border-indigo-500"
            >
              Inspect Object
            </button>
          )}
        </form>
        {resolved && (
          <div className="mt-3 space-y-1 rounded-lg border border-slate-800 bg-slate-950/80 p-3 font-mono">
            <p className="break-all">
              <span className="text-slate-400">Physical: </span>
              <span className="text-emerald-300">{resolved.physical}</span>
            </p>
            <p className="break-all">
              <span className="text-slate-400">Pinned: </span>
              <span className="text-indigo-300">{resolved.pinned ?? "—"}</span>
            </p>
            <p className="text-slate-400">
              Store: {resolved.store} ({resolved.driver})
            </p>
          </div>
        )}
      </section>
      )}

      {activeTab === "files" && (
        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
          <h2 className="text-sm font-semibold text-white">Raw files:// Catalog Entries ({fileItems.length})</h2>
          {fileItems.length === 0 ? (
            <p className="mt-3 text-slate-500">
              No raw <span className="font-mono">files://</span> entries discovered. Use the Raw URI Resolver above to
              inspect physical paths directly.
            </p>
          ) : (
            <div className="mt-3 space-y-2">
              {fileItems
                .filter((item) => !q || item.uri.toLowerCase().includes(q) || item.name.toLowerCase().includes(q))
                .map((item) => (
                  <div
                    key={item.uri}
                    className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                  >
                    <span className="break-all font-mono text-slate-200">{item.uri}</span>
                    <button
                      type="button"
                      onClick={() => onNavigate(dataUriToPath(item.uri))}
                      className="shrink-0 rounded border border-slate-700 px-2 py-1 text-[11px] text-indigo-300 hover:border-indigo-500"
                    >
                      Inspect
                    </button>
                  </div>
                ))}
            </div>
          )}
        </section>
      )}

      {activeTab === "policies" && (
        <div className="space-y-4">
          <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <h2 className="text-sm font-semibold text-white">Active Governance Hooks &amp; Tenant Boundaries</h2>
            <dl className="mt-3 grid gap-3 sm:grid-cols-2">
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <dt className="text-slate-400">Active provcat hooks</dt>
                <dd className="mt-1 font-mono text-slate-200">
                  {(config?.hooks ?? []).length > 0 ? config!.hooks.join(", ") : "none configured"}
                </dd>
              </div>
              <div className="rounded-lg border border-slate-800 bg-slate-950/70 p-3">
                <dt className="text-slate-400">Configured tenants</dt>
                <dd className="mt-1 font-mono text-slate-200">
                  {(config?.tenants ?? []).length > 0 ? config!.tenants.join(", ") : "shared / single-tenant"}
                </dd>
              </div>
            </dl>
          </section>
          <ElementInspector
            resource="config"
            kind="uri"
            showLineage={false}
            initialTab="permissions"
            hideTabs={true}
            onAuthExpired={onAuthExpired}
          />
        </div>
      )}

      {deletePreview && (
        <div className="rounded-xl border border-amber-700 bg-amber-950/40 p-4 text-sm">
          <p className="font-semibold text-amber-200">
            Confirm delete {deletePreview.kind}: <span className="font-mono">{deletePreview.uri}</span>
          </p>
          <p className="mt-1 text-xs text-amber-300">
            Affected URIs: {(deletePreview.preview.affected ?? []).join(", ") || "none"}
          </p>
          <div className="mt-3 flex gap-2">
            <button
              type="button"
              onClick={() => void confirmDelete()}
              className="rounded-lg bg-rose-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-500"
            >
              Confirm Delete
            </button>
            <button
              type="button"
              onClick={() => setDeletePreview(null)}
              className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-300"
            >
              Cancel
            </button>
          </div>
        </div>
      )}

      {(activeTab === "all" || activeTab === "stores" || activeTab === "schemes" || activeTab === "entries" || activeTab === "stages") && (
      <div className={`grid gap-6 ${activeTab === "all" ? "lg:grid-cols-2" : ""}`}>
        {(activeTab === "all" || activeTab === "stores") && (
        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <h2 className="text-sm font-semibold text-white">
            Stores ({config?.stores.length ?? 0})
            <HelpTip
              title="Configured Stores"
              body="Physical storage backends configured in provcat. Rooted file stores support .provcat/ commits by default."
              docPath="nouns-and-uris.html"
            />
          </h2>
          <div className="mt-3 space-y-2 text-xs">
            {(config?.stores ?? [])
              .filter((s) => !q || s.name.toLowerCase().includes(q) || s.driver.toLowerCase().includes(q))
              .map((s) => (
                <div
                  key={s.name}
                  className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                >
                  <div>
                    <button
                      type="button"
                      onClick={() => setSelectedEl({ resource: s.name, kind: "store" })}
                      className="font-mono font-semibold text-indigo-300 hover:underline"
                    >
                      {s.name}
                    </button>
                    <span className="ml-2 rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">{s.driver}</span>
                    {s.supports_commits && (
                      <span className="ml-1 rounded bg-emerald-950/70 px-1.5 py-0.5 text-[11px] text-emerald-300">
                        {s.driver === "file" ? ".provcat/ commits" : "commits"}
                      </span>
                    )}
                    <p className="mt-1 text-slate-400">{s.boundary}</p>
                  </div>
                  {config?.writable && !s.built_in && (
                    <button
                      type="button"
                      onClick={() => void requestDeletePreview("store", s.name, undefined, s.tenant)}
                      className="rounded border border-rose-800/70 px-2 py-1 text-[11px] text-rose-300 hover:bg-rose-950"
                    >
                      Delete
                    </button>
                  )}
                </div>
              ))}
          </div>
        </section>
        )}

        {(activeTab === "all" || activeTab === "schemes") && (
        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <h2 className="text-sm font-semibold text-white">
            Schemes ({config?.schemes.length ?? 0})
            <HelpTip
              title="Logical URI Schemes"
              body="Template rules translating logical URIs (data://, experiment://, run://, model://, agent://, prompt://, skill://, answer://) into physical store targets."
              docPath="nouns-and-uris.html"
            />
          </h2>
          <div className="mt-3 space-y-2 text-xs">
            {(config?.schemes ?? [])
              .filter((sc) => !q || sc.name.toLowerCase().includes(q) || sc.target.toLowerCase().includes(q))
              .map((sc) => (
                <div
                  key={sc.name}
                  className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                >
                  <div className="min-w-0">
                    <button
                      type="button"
                      onClick={() => setSelectedEl({ resource: sc.name, kind: "scheme" })}
                      className="font-mono font-semibold text-indigo-300 hover:underline"
                    >
                      {sc.name}://{sc.parts.join("/")}
                    </button>
                    <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {sc.target}</p>
                  </div>
                  {config?.writable && (
                    <button
                      type="button"
                      onClick={() => void requestDeletePreview("scheme", sc.name)}
                      className="shrink-0 rounded border border-rose-800/70 px-2 py-1 text-[11px] text-rose-300 hover:bg-rose-950"
                    >
                      Delete
                    </button>
                  )}
                </div>
              ))}
          </div>
        </section>
        )}

        {(activeTab === "all" || activeTab === "entries") && (
        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <h2 className="text-sm font-semibold text-white">
            Entries ({config?.entries.length ?? 0})
            <HelpTip
              title="Explicit Catalog Entries"
              body="Direct logical-to-physical mappings that override scheme templates for a specific URI prefix."
              docPath="nouns-and-uris.html"
            />
          </h2>
          <div className="mt-3 space-y-2 text-xs">
            {(config?.entries ?? [])
              .filter((en) => !q || en.prefix.toLowerCase().includes(q) || en.target.toLowerCase().includes(q))
              .map((en) => (
                <div
                  key={en.prefix}
                  className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                >
                  <div className="min-w-0">
                    <button
                      type="button"
                      onClick={() => setSelectedEl({ resource: en.prefix, kind: "entry" })}
                      className="break-all font-mono font-semibold text-indigo-300 hover:underline"
                    >
                      {en.prefix}
                    </button>
                    <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {en.target}</p>
                  </div>
                  <div className="flex shrink-0 gap-1.5">
                    <button
                      type="button"
                      onClick={() => onNavigate(dataUriToPath(en.prefix))}
                      className="rounded border border-slate-700 px-2 py-1 text-[11px] text-slate-200 hover:border-indigo-500"
                    >
                      Browse
                    </button>
                    {config?.writable && (
                      <button
                        type="button"
                        onClick={() => void requestDeletePreview("entry", en.prefix, undefined, en.tenant)}
                        className="rounded border border-rose-800/70 px-2 py-1 text-[11px] text-rose-300 hover:bg-rose-950"
                      >
                        Delete
                      </button>
                    )}
                  </div>
                </div>
              ))}
            {(config?.entries.length ?? 0) === 0 && <p className="text-slate-500">No explicit entries configured.</p>}
          </div>
        </section>
        )}

        {(activeTab === "all" || activeTab === "stages") && (
        <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <h2 className="text-sm font-semibold text-white">
            Stages ({config?.stages.length ?? 0})
            <HelpTip
              title="Stage Pointers (?at=stage:...)"
              body="Named mutable pointers (such as prod or staging) resolved by provcat to an immutable commit or branch target."
              docPath="provcat-features.html"
            />
          </h2>
          <div className="mt-3 space-y-2 text-xs">
            {(config?.stages ?? [])
              .filter((st) => !q || st.uri.toLowerCase().includes(q) || st.stage.toLowerCase().includes(q))
              .map((st) => (
                <div
                  key={`${st.uri}::${st.stage}`}
                  className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                >
                  <div className="min-w-0">
                    <button
                      type="button"
                      onClick={() => setSelectedEl({ resource: st.uri, kind: "stage" })}
                      className="break-all font-mono font-semibold text-indigo-300 hover:underline"
                    >
                      {st.uri}?at=stage:{st.stage}
                    </button>
                    <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {st.target}</p>
                  </div>
                  <div className="flex shrink-0 gap-1.5">
                    <button
                      type="button"
                      onClick={() => onNavigate(dataUriToPath(`${st.uri}?at=stage:${st.stage}`))}
                      className="rounded border border-slate-700 px-2 py-1 text-[11px] text-slate-200 hover:border-indigo-500"
                    >
                      Open
                    </button>
                    {config?.writable && (
                      <button
                        type="button"
                        onClick={() => void requestDeletePreview("stage", st.uri, st.stage, st.tenant)}
                        className="rounded border border-rose-800/70 px-2 py-1 text-[11px] text-rose-300 hover:bg-rose-950"
                      >
                        Delete
                      </button>
                    )}
                  </div>
                </div>
              ))}
            {(config?.stages.length ?? 0) === 0 && <p className="text-slate-500">No stages configured.</p>}
          </div>
        </section>
        )}
      </div>
      )}

      {config?.writable && activeTab !== "files" && activeTab !== "policies" && (
        <form onSubmit={(e) => void handleAddElement(e)} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
          <h2 className="text-sm font-semibold text-white">Add Configuration Element</h2>
          <div className="mt-3 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <select
              aria-label="Element kind"
              value={addKind}
              onChange={(e) => setAddKind(e.target.value as "entry" | "stage" | "scheme" | "store")}
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
            >
              <option value="entry">Entry</option>
              <option value="stage">Stage</option>
              <option value="scheme">Scheme</option>
              <option value="store">Store (remote)</option>
            </select>
            <input
              required
              value={addKey}
              onChange={(e) => setAddKey(e.target.value)}
              placeholder="Prefix, URI, scheme or store name"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
            />
            {addKind === "stage" && (
              <input
                required
                value={addStageName}
                onChange={(e) => setAddStageName(e.target.value)}
                placeholder="Stage name"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
              />
            )}
            {addKind === "scheme" && (
              <input
                required
                value={addParts}
                onChange={(e) => setAddParts(e.target.value)}
                placeholder="Parts (comma-separated)"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
              />
            )}
            {addKind === "store" && (
              <input
                required
                value={addDriver}
                onChange={(e) => setAddDriver(e.target.value)}
                placeholder="Driver (s3, lakefs, gcs, github, hf)"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
              />
            )}
            <input
              required={addKind !== "store"}
              value={addTarget}
              onChange={(e) => setAddTarget(e.target.value)}
              placeholder={addKind === "store" ? "Optional endpoint_url" : "Target URI or selector"}
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
            />
            {(addKind === "entry" || addKind === "scheme") && (
              <input
                value={addRef}
                onChange={(e) => setAddRef(e.target.value)}
                placeholder="Optional default ref"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
              />
            )}
            {addKind !== "scheme" && (
              <input
                value={addTenant}
                onChange={(e) => setAddTenant(e.target.value)}
                placeholder="Optional tenant"
                className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
              />
            )}
          </div>
          <button
            type="submit"
            className="mt-3 rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white hover:bg-indigo-500"
          >
            Save {addKind}
          </button>
        </form>
      )}

      {selectedEl && (
        <ElementInspector
          resource={selectedEl.resource}
          kind={selectedEl.kind}
          showLineage={selectedEl.kind === "entry" || selectedEl.kind === "stage"}
          onAuthExpired={onAuthExpired}
        />
      )}
    </div>
  );
}
