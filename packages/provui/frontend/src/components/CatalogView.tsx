import { useCallback, useEffect, useState } from "react";
import {
  ApiError,
  branchCatalogUri,
  catCatalogUri,
  commitCatalogUri,
  createCatalogElement,
  deleteCatalogElement,
  fetchApps,
  fetchCatalogConfig,
  fetchCatalogItems,
  listCatalogUri,
  mergeCatalogUri,
  registerTourApps,
  resolveCatalogUri,
  showApp,
  statCatalogUri,
  upsertApp,
} from "../api";
import type {
  AppShowResponse,
  AppsListResponse,
  CatalogCatResponse,
  CatalogConfigResponse,
  CatalogItemsResponse,
  CatalogLsResponse,
  CatalogResolveResponse,
  CatalogStatResponse,
  CatalogTab,
  DeleteElementResponse,
} from "../types";
import type { NavState } from "../urlState";
import { ElementInspector } from "./ElementInspector";

interface CatalogViewProps {
  nav: NavState;
  onNavigate: (next: Partial<NavState>, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const SELECTOR_KINDS = ["", "branch", "commit", "version", "stage", "ts"] as const;

function joinCatalogUri(currentUri: string, childName: string): string {
  const idx = currentUri.indexOf("?at=");
  const rawBase = idx >= 0 ? currentUri.slice(0, idx) : currentUri;
  const base = rawBase.endsWith("://") ? rawBase : rawBase.replace(/\/$/, "");
  const query = idx >= 0 ? currentUri.slice(idx) : "";
  return `${base}/${encodeURIComponent(childName)}${query}`;
}

function parentCatalogUri(currentUri: string, rootUris: readonly string[]): string | null {
  const idx = currentUri.indexOf("?at=");
  const base = (idx >= 0 ? currentUri.slice(0, idx) : currentUri).replace(/\/$/, "");
  const query = idx >= 0 ? currentUri.slice(idx) : "";
  if (rootUris.some((root) => base === root.replace(/\/$/, ""))) {
    return null;
  }
  const schemeEnd = base.indexOf("://");
  if (schemeEnd < 0) return null;
  const rest = base.slice(schemeEnd + 3);
  const lastSlash = rest.lastIndexOf("/");
  if (lastSlash <= 0) return null;
  const parentBase = `${base.slice(0, schemeEnd + 3)}${rest.slice(0, lastSlash)}`;
  if (rootUris.length > 0 && !rootUris.some((root) => {
    const cleanRoot = root.replace(/\/$/, "");
    return parentBase === cleanRoot || parentBase.startsWith(`${cleanRoot}/`);
  })) {
    return null;
  }
  return `${parentBase}${query}`;
}

function formatBackendLabel(backend?: string, location?: string): string {
  if (backend === "etcd") return `etcd (${location ?? "cluster"})`;
  if (backend === "yaml") return "catalog config";
  return "default catalog";
}

export function CatalogView({ nav, onNavigate, onAuthExpired }: CatalogViewProps) {
  const [tenantFilter, setTenantFilter] = useState<string>("");
  const [schemeFilter, setSchemeFilter] = useState<string>("");
  const [itemsData, setItemsData] = useState<CatalogItemsResponse | null>(null);
  const [itemsLoading, setItemsLoading] = useState(false);

  const [config, setConfig] = useState<CatalogConfigResponse | null>(null);
  const [configError, setConfigError] = useState<string | null>(null);
  const [selectedConfigEl, setSelectedConfigEl] = useState<{
    resource: string;
    kind: "store" | "scheme" | "entry" | "stage";
  } | null>(null);

  // Add config element form state (Systems Config tab)
  const [addKind, setAddKind] = useState<"entry" | "stage" | "scheme" | "store">("entry");
  const [addKey, setAddKey] = useState("");
  const [addStageName, setAddStageName] = useState("prod");
  const [addTarget, setAddTarget] = useState("");
  const [addRef, setAddRef] = useState("");
  const [addParts, setAddParts] = useState("org,domain,env,name");
  const [addDriver, setAddDriver] = useState("s3");
  const [addTenant, setAddTenant] = useState("");
  const [configNotice, setConfigNotice] = useState<string | null>(null);

  // Delete preview modal state
  const [deletePreview, setDeletePreview] = useState<{
    kind: "entry" | "stage" | "scheme" | "store";
    uri: string;
    stage?: string;
    tenant?: string | null;
    preview: DeleteElementResponse;
  } | null>(null);

  // Data Browser & Resolver state
  const [uriInput, setUriInput] = useState(nav.uri);
  const [selKind, setSelKind] = useState<string>("");
  const [selVal, setSelVal] = useState<string>("");
  const [resolved, setResolved] = useState<CatalogResolveResponse | null>(null);
  const [listing, setListing] = useState<CatalogLsResponse | null>(null);
  const [statInfo, setStatInfo] = useState<CatalogStatResponse | null>(null);
  const [catInfo, setCatInfo] = useState<CatalogCatResponse | null>(null);
  const [browserError, setBrowserError] = useState<string | null>(null);
  const [browserNotice, setBrowserNotice] = useState<string | null>(null);

  // Object write / history forms
  const [putPath, setPutPath] = useState("");
  const [putContent, setPutContent] = useState("");
  const [commitMsg, setCommitMsg] = useState("");
  const [branchUri, setBranchUri] = useState("");
  const [branchSource, setBranchSource] = useState("main");
  const [mergeSource, setMergeSource] = useState("");
  const [mergeMsg, setMergeMsg] = useState("");

  // Apps state
  const [appsData, setAppsData] = useState<AppsListResponse | null>(null);
  const [selectedApp, setSelectedApp] = useState<AppShowResponse | null>(null);
  const [appsError, setAppsError] = useState<string | null>(null);
  const [appsNotice, setAppsNotice] = useState<string | null>(null);
  const [appUriForm, setAppUriForm] = useState("app://acme/risk/dev/assistant");
  const [appKindForm, setAppKindForm] = useState<"agent" | "eval" | "workflow" | "service">("agent");
  const [appDescForm, setAppDescForm] = useState("");
  const [appOwnerForm, setAppOwnerForm] = useState("");
  const [appDefaultExpForm, setAppDefaultExpForm] = useState("");
  const [appCanaryExpsForm, setAppCanaryExpsForm] = useState("");
  const [appExpsForm, setAppExpsForm] = useState("");
  const [appAgentsForm, setAppAgentsForm] = useState("");
  const [appEntrypointForm, setAppEntrypointForm] = useState("");
  const [appSupportsOnlineForm, setAppSupportsOnlineForm] = useState(false);
  const [registeringTours, setRegisteringTours] = useState(false);

  const handleApiError = useCallback(
    (err: unknown, setter: (msg: string) => void) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setter(err instanceof Error ? err.message : "Request failed.");
    },
    [onAuthExpired],
  );

  const loadItems = useCallback(() => {
    setItemsLoading(true);
    setBrowserError(null);
    fetchCatalogItems(schemeFilter || undefined, tenantFilter || undefined)
      .then((data) => setItemsData(data))
      .catch((err) => handleApiError(err, setBrowserError))
      .finally(() => setItemsLoading(false));
  }, [schemeFilter, tenantFilter, handleApiError]);

  const loadConfig = useCallback(() => {
    setConfigError(null);
    fetchCatalogConfig(tenantFilter || undefined)
      .then((data) => setConfig(data))
      .catch((err) => handleApiError(err, setConfigError));
  }, [tenantFilter, handleApiError]);

  useEffect(() => {
    loadItems();
  }, [loadItems]);

  useEffect(() => {
    if (nav.tab === "config") {
      loadConfig();
    }
  }, [nav.tab, loadConfig]);

  const inspectUri = useCallback(
    async (rawUri: string) => {
      const target = rawUri.trim();
      if (!target) return;
      setBrowserError(null);
      setBrowserNotice(null);
      setListing(null);
      setStatInfo(null);
      setCatInfo(null);
      try {
        const res = await resolveCatalogUri(target, true);
        setResolved(res);
      } catch (err) {
        setResolved(null);
        handleApiError(err, setBrowserError);
        return;
      }
      try {
        const st = await statCatalogUri(target);
        setStatInfo(st);
        if (st.kind === "folder") {
          const ls = await listCatalogUri(target);
          setListing(ls);
        } else {
          const preview = await catCatalogUri(target);
          setCatInfo(preview);
        }
      } catch (err) {
        handleApiError(err, setBrowserError);
      }
    },
    [handleApiError],
  );

  // Auto-select the first real data file (or folder) on Data tab when no URI is selected yet.
  useEffect(() => {
    if (nav.tab !== "data" || nav.uri || !itemsData) return;
    const firstFile = itemsData.items.find((i) => i.kind === "file");
    const firstTarget = firstFile ?? itemsData.items[0];
    if (firstTarget) {
      onNavigate({ section: "catalog", tab: "data", uri: firstTarget.uri }, { replace: true });
    }
  }, [nav.tab, nav.uri, itemsData, onNavigate]);

  useEffect(() => {
    setUriInput(nav.uri);
    setPutPath("");
    if (nav.tab === "data" && nav.uri) {
      void inspectUri(nav.uri);
    }
  }, [nav.tab, nav.uri, inspectUri]);

  const loadApps = useCallback(() => {
    setAppsError(null);
    fetchApps()
      .then((data) => setAppsData(data))
      .catch((err) => handleApiError(err, setAppsError));
  }, [handleApiError]);

  useEffect(() => {
    if (nav.tab === "apps") {
      loadApps();
    }
  }, [nav.tab, loadApps]);

  function openInBrowser(uri: string) {
    setUriInput(uri);
    onNavigate({ section: "catalog", tab: "data", uri });
  }

  function applyBrowserUri() {
    const base = uriInput.trim().split("?at=", 1)[0];
    const full = selKind && selVal.trim() ? `${base}?at=${selKind}:${selVal.trim()}` : uriInput.trim();
    if (!full) return;
    if (full === nav.uri && nav.tab === "data") {
      void inspectUri(full);
    } else {
      onNavigate({ section: "catalog", tab: "data", uri: full });
    }
  }

  async function handleAddConfigElement(e: React.FormEvent) {
    e.preventDefault();
    setConfigError(null);
    setConfigNotice(null);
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
      setConfigNotice(`Saved ${addKind} ${addKey.trim()}.`);
      setAddKey("");
      setAddTarget("");
      loadConfig();
      loadItems();
    } catch (err) {
      handleApiError(err, setConfigError);
    }
  }

  async function requestDeletePreview(
    kind: "entry" | "stage" | "scheme" | "store",
    uri: string,
    stage?: string,
    tenant?: string | null,
  ) {
    setConfigError(null);
    try {
      const preview = await deleteCatalogElement({ kind, uri, stage, tenant, dryRun: true });
      setDeletePreview({ kind, uri, stage, tenant, preview });
    } catch (err) {
      handleApiError(err, setConfigError);
    }
  }

  async function confirmDeleteConfigElement() {
    if (!deletePreview) return;
    try {
      await deleteCatalogElement({
        kind: deletePreview.kind,
        uri: deletePreview.uri,
        stage: deletePreview.stage,
        tenant: deletePreview.tenant,
        dryRun: false,
      });
      setConfigNotice(`Deleted ${deletePreview.kind} ${deletePreview.uri}.`);
      setDeletePreview(null);
      loadConfig();
      loadItems();
    } catch (err) {
      handleApiError(err, setConfigError);
    }
  }

  async function handlePutObject(e: React.FormEvent) {
    e.preventDefault();
    const targetUri = putPath.trim() || (statInfo?.kind === "file" ? nav.uri : "");
    if (!targetUri) {
      setBrowserError("Enter a target file URI before writing an object.");
      return;
    }
    setBrowserError(null);
    setBrowserNotice(null);
    try {
      const out = await createCatalogElement({ kind: "object", uri: targetUri, content: putContent });
      setBrowserNotice(`Wrote ${targetUri} (${String(out.size ?? 0)} bytes).`);
      setPutContent("");
      loadItems();
      await inspectUri(nav.uri || targetUri);
    } catch (err) {
      handleApiError(err, setBrowserError);
    }
  }

  async function handleDeleteObject() {
    if (!nav.uri) return;
    setBrowserError(null);
    setBrowserNotice(null);
    try {
      await deleteCatalogElement({ kind: "object", uri: nav.uri, dryRun: false });
      setBrowserNotice(`Deleted ${nav.uri}.`);
      setCatInfo(null);
      setStatInfo(null);
      loadItems();
    } catch (err) {
      handleApiError(err, setBrowserError);
    }
  }

  async function handleCommit(e: React.FormEvent) {
    e.preventDefault();
    if (!nav.uri || !commitMsg.trim()) return;
    setBrowserError(null);
    try {
      const res = await commitCatalogUri({ uri: nav.uri, message: commitMsg.trim() });
      setBrowserNotice(`Committed: ${res.pinned}`);
      setCommitMsg("");
      await inspectUri(nav.uri);
    } catch (err) {
      handleApiError(err, setBrowserError);
    }
  }

  async function handleBranch(e: React.FormEvent) {
    e.preventDefault();
    if (!branchUri.trim() || !branchSource.trim()) return;
    setBrowserError(null);
    try {
      const res = await branchCatalogUri({ uri: branchUri.trim(), source: branchSource.trim() });
      setBrowserNotice(`Created branch: ${res.physical}`);
    } catch (err) {
      handleApiError(err, setBrowserError);
    }
  }

  async function handleMerge(e: React.FormEvent) {
    e.preventDefault();
    if (!nav.uri || !mergeSource.trim()) return;
    setBrowserError(null);
    try {
      const res = await mergeCatalogUri({ uri: nav.uri, source: mergeSource.trim(), message: mergeMsg.trim() });
      setBrowserNotice(`Merged into ${res.pinned}`);
      setMergeSource("");
      setMergeMsg("");
      await inspectUri(nav.uri);
    } catch (err) {
      handleApiError(err, setBrowserError);
    }
  }

  async function handleInspectApp(uri: string) {
    setAppsError(null);
    try {
      const detail = await showApp(uri);
      setSelectedApp(detail);
      setAppUriForm(detail.app.uri);
      setAppKindForm(detail.app.app.kind);
      setAppDescForm(detail.app.app.description);
      setAppOwnerForm(detail.app.app.owner);
      setAppDefaultExpForm(detail.app.app.default_experiment || "");
      setAppCanaryExpsForm((detail.app.app.canary_experiments ?? []).join("\n"));
      setAppExpsForm(detail.app.app.experiments.join("\n"));
      setAppAgentsForm(detail.app.app.agents.join("\n"));
      setAppEntrypointForm(detail.app.app.entrypoint || "");
      setAppSupportsOnlineForm(Boolean(detail.app.app.supports_online));
    } catch (err) {
      handleApiError(err, setAppsError);
    }
  }

  async function handleRegisterTours() {
    setRegisteringTours(true);
    setAppsError(null);
    setAppsNotice(null);
    try {
      const res = await registerTourApps();
      setAppsNotice(
        `Registered ${res.count} built-in tutorial and tour apps under app://${res.org}/${res.team}/${res.env}/`,
      );
      loadApps();
      loadItems();
    } catch (err) {
      handleApiError(err, setAppsError);
    } finally {
      setRegisteringTours(false);
    }
  }

  async function handleSaveApp(e: React.FormEvent) {
    e.preventDefault();
    setAppsError(null);
    setAppsNotice(null);
    try {
      const res = await upsertApp({
        uri: appUriForm.trim(),
        kind: appKindForm,
        description: appDescForm.trim(),
        owner: appOwnerForm.trim(),
        default_experiment: appDefaultExpForm.trim() || null,
        canary_experiments: appCanaryExpsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        experiments: appExpsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        agents: appAgentsForm
          .split("\n")
          .map((s) => s.trim())
          .filter(Boolean),
        entrypoint: appEntrypointForm.trim(),
        supports_online: appSupportsOnlineForm,
      });
      setAppsNotice(`Saved ${res.app.uri} (sha256: ${res.app.sha256.slice(0, 12)})`);
      loadApps();
      await handleInspectApp(res.app.uri);
    } catch (err) {
      handleApiError(err, setAppsError);
    }
  }

  const tabs: { id: CatalogTab; label: string }[] = [
    { id: "data", label: "Data" },
    { id: "apps", label: "Applications (app://)" },
    { id: "config", label: "Config (Systems)" },
  ];

  const q = nav.q.trim().toLowerCase();
  const isFixedSelector = /\?at=(commit|version|ts|tag):/.test(nav.uri);
  const rootUris = (itemsData?.roots ?? []).map((r) => r.uri);
  const parentUri = nav.uri ? parentCatalogUri(nav.uri, rootUris) : null;

  const visibleItems = (itemsData?.items ?? []).filter(
    (item) =>
      !q ||
      item.uri.toLowerCase().includes(q) ||
      item.name.toLowerCase().includes(q) ||
      item.scheme.toLowerCase().includes(q),
  );

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Catalog (provcat)</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">Data Catalog</h1>
          <p className="mt-1 text-xs text-slate-400">
            Backend:{" "}
            <span className="font-mono text-slate-300">
              {formatBackendLabel(itemsData?.backend ?? config?.backend, itemsData?.location ?? config?.location)}
            </span>
            {itemsData && (
              <span className="ml-2 text-slate-500">
                &middot; {itemsData.items.length} item{itemsData.items.length === 1 ? "" : "s"}
              </span>
            )}
          </p>
        </div>

        <div className="flex gap-2">
          {tabs.map((t) => (
            <button
              key={t.id}
              type="button"
              onClick={() => onNavigate({ section: "catalog", tab: t.id })}
              className={`rounded-lg px-3.5 py-2 text-xs font-medium transition ${
                nav.tab === t.id
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500 hover:text-white"
              }`}
            >
              {t.label}
            </button>
          ))}
        </div>
      </div>

      {/* DATA TAB (DEFAULT FRONT PAGE) */}
      {nav.tab === "data" && (
        <div className="space-y-6">
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="flex flex-wrap gap-2">
              <input
                value={uriInput}
                onChange={(e) => setUriInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") applyBrowserUri();
                }}
                placeholder="Jump to a logical URI (e.g. files://acme/demo/revenue-q4.csv or app://acme/risk/dev/revenue-assistant)"
                className="min-w-64 flex-1 rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-white"
              />
              <select
                aria-label="Selector type"
                value={selKind}
                onChange={(e) => setSelKind(e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 text-xs text-white"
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
                  className="w-40 rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 font-mono text-xs text-white"
                />
              )}
              <button
                type="button"
                onClick={applyBrowserUri}
                className="rounded-lg bg-indigo-600 px-4 py-2 text-xs font-medium text-white hover:bg-indigo-500"
              >
                Open URI
              </button>
            </div>
          </div>

          {browserError && (
            <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
              {browserError}
            </div>
          )}
          {browserNotice && (
            <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
              {browserNotice}
            </div>
          )}

          <div className="grid gap-6 lg:grid-cols-12">
            {/* LEFT PANE: REAL CATALOGED DATA */}
            <aside className="space-y-4 lg:col-span-4">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-4">
                <div className="flex items-center justify-between">
                  <h2 className="text-sm font-semibold text-white">Cataloged Items</h2>
                  <button
                    type="button"
                    onClick={loadItems}
                    className="text-xs text-indigo-400 hover:text-indigo-300"
                  >
                    Refresh
                  </button>
                </div>

                {(itemsData?.schemes.length ?? 0) > 0 && (
                  <div className="mt-3 flex flex-wrap gap-1.5">
                    <button
                      type="button"
                      onClick={() => setSchemeFilter("")}
                      className={`rounded-md px-2 py-1 text-[11px] font-medium ${
                        schemeFilter === ""
                          ? "bg-indigo-600 text-white"
                          : "border border-slate-700 text-slate-300 hover:border-slate-500"
                      }`}
                    >
                      All
                    </button>
                    {(itemsData?.schemes ?? []).map((sc) => (
                      <button
                        key={sc}
                        type="button"
                        onClick={() => setSchemeFilter(sc)}
                        className={`rounded-md px-2 py-1 font-mono text-[11px] ${
                          schemeFilter === sc
                            ? "bg-indigo-600 text-white"
                            : "border border-slate-700 text-slate-300 hover:border-slate-500"
                        }`}
                      >
                        {sc}://
                      </button>
                    ))}
                  </div>
                )}

                <div className="mt-3 max-h-[34rem] space-y-1.5 overflow-y-auto">
                  {itemsLoading && !itemsData && <p className="text-xs text-slate-400">Loading cataloged data...</p>}
                  {visibleItems.map((item) => {
                    const selected = nav.uri.split("?at=", 1)[0] === item.uri;
                    return (
                      <button
                        key={item.uri}
                        type="button"
                        onClick={() => openInBrowser(item.uri)}
                        className={`block w-full rounded-lg border p-2.5 text-left text-xs transition ${
                          selected
                            ? "border-indigo-500 bg-indigo-950/50"
                            : "border-slate-800 bg-slate-950/70 hover:border-slate-600"
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="truncate font-mono font-semibold text-white">
                            {item.name}
                            {item.kind === "folder" ? "/" : ""}
                          </span>
                          <span className="shrink-0 rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-slate-300">
                            {item.scheme}
                          </span>
                        </div>
                        <p className="mt-1 truncate font-mono text-[11px] text-slate-400">{item.uri}</p>
                        <div className="mt-1.5 flex flex-wrap items-center gap-1.5 text-[10px] text-slate-500">
                          <span>{item.kind}</span>
                          {item.size !== null && <span>&middot; {item.size} B</span>}
                          {item.stages.map((st) => (
                            <span
                              key={st}
                              className="rounded bg-emerald-950/80 px-1.5 py-0.5 font-mono text-emerald-300"
                            >
                              stage:{st}
                            </span>
                          ))}
                        </div>
                      </button>
                    );
                  })}
                  {!itemsLoading && visibleItems.length === 0 && (
                    <p className="rounded-lg border border-slate-800 bg-slate-950/60 p-3 text-xs text-slate-400">
                      No cataloged datasets or files found under the active schemes. Enter a URI above or configure
                      stores and schemes in Config (Systems).
                    </p>
                  )}
                </div>
              </section>
            </aside>

            {/* RIGHT PANE: SELECTED DATASET / FOLDER WORKSPACE */}
            <div className="space-y-5 lg:col-span-8">
              {!nav.uri && !resolved && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-8 text-sm text-slate-400">
                  Select a dataset, file or folder on the left, or enter any logical URI above to preview contents,
                  inspect versions, check permissions and trace runs.
                </section>
              )}

              {nav.uri && (
                <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-slate-900 px-5 py-3">
                  <div className="min-w-0">
                    <p className="truncate font-mono text-sm font-semibold text-white">{nav.uri}</p>
                    {statInfo && (
                      <p className="mt-0.5 text-xs text-slate-400">
                        {statInfo.kind}
                        {statInfo.size !== null ? ` · ${statInfo.size} bytes` : ""}
                        {statInfo.version ? ` · version ${statInfo.version}` : ""}
                      </p>
                    )}
                  </div>
                  {parentUri && (
                    <button
                      type="button"
                      onClick={() => openInBrowser(parentUri)}
                      className="rounded-lg border border-slate-700 px-3 py-1 text-xs text-slate-200 hover:border-indigo-500"
                    >
                      &uarr; Parent folder
                    </button>
                  )}
                </div>
              )}

              {listing && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">Folder Contents ({listing.entries.length})</h2>
                  <div className="mt-3 overflow-x-auto">
                    <table className="w-full text-left text-xs">
                      <thead>
                        <tr className="border-b border-slate-800 text-slate-400">
                          <th className="py-2 pr-3 font-medium">Name</th>
                          <th className="px-2 py-2 font-medium">Kind</th>
                          <th className="px-2 py-2 font-medium">Size</th>
                          <th className="px-2 py-2 font-medium">Version</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-slate-800/70">
                        {listing.entries.map((entry) => (
                          <tr key={entry.uri}>
                            <td className="py-2 pr-3 font-mono">
                              <button
                                type="button"
                                onClick={() => openInBrowser(joinCatalogUri(nav.uri, entry.name))}
                                className="text-indigo-300 hover:underline"
                              >
                                {entry.name}
                                {entry.kind === "folder" ? "/" : ""}
                              </button>
                            </td>
                            <td className="px-2 py-2 text-slate-300">{entry.kind}</td>
                            <td className="px-2 py-2 font-mono text-slate-300">
                              {entry.size !== null ? `${entry.size} B` : "—"}
                            </td>
                            <td className="px-2 py-2 font-mono text-[11px] text-slate-400">{entry.version ?? "—"}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </section>
              )}

              {catInfo && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-sm font-semibold text-white">
                      File Preview ({catInfo.bytes_read} bytes{catInfo.truncated ? ", truncated" : ""})
                    </h2>
                    <span className="font-mono text-[11px] text-slate-400">
                      sha256: {catInfo.sample_sha256.slice(0, 16)}...
                    </span>
                  </div>
                  <pre className="mt-3 max-h-96 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-4 font-mono text-xs text-slate-200">
                    {catInfo.is_text ? catInfo.text : `[binary base64]\n${catInfo.content_b64 ?? ""}`}
                  </pre>
                </section>
              )}

              {resolved && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-sm font-semibold text-white">Resolution &amp; Pin Trace</h2>
                    <div className="flex gap-1.5">
                      <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-300">
                        store: {resolved.store} ({resolved.driver})
                      </span>
                      {resolved.read_only && (
                        <span className="rounded bg-amber-950/70 px-2 py-0.5 text-amber-300">read-only</span>
                      )}
                    </div>
                  </div>
                  <dl className="mt-3 space-y-1.5 font-mono">
                    <div>
                      <dt className="inline text-slate-400">Logical: </dt>
                      <dd className="inline break-all text-slate-200">{resolved.logical}</dd>
                    </div>
                    <div>
                      <dt className="inline text-slate-400">Physical: </dt>
                      <dd className="inline break-all text-emerald-300">{resolved.physical}</dd>
                    </div>
                    <div>
                      <dt className="inline text-slate-400">Pinned: </dt>
                      <dd className="inline break-all text-indigo-300">
                        {resolved.pinned ?? (resolved.pin_error ? `(${resolved.pin_error})` : "—")}
                      </dd>
                    </div>
                  </dl>
                  {resolved.via.length > 0 && (
                    <ol className="mt-3 list-inside list-decimal space-y-1 rounded-lg bg-slate-950/80 p-3 font-mono text-[11px] text-slate-300">
                      {resolved.via.map((step, i) => (
                        <li key={i}>{step}</li>
                      ))}
                    </ol>
                  )}
                </section>
              )}

              {statInfo && statInfo.commits.length > 0 && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">Commit History ({statInfo.commits.length})</h2>
                  <div className="mt-3 space-y-2 text-xs">
                    {statInfo.commits.map((c) => (
                      <div
                        key={c.id}
                        className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3"
                      >
                        <div>
                          <button
                            type="button"
                            onClick={() => openInBrowser(`${nav.uri.split("?at=", 1)[0]}?at=commit:${c.id}`)}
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

              {resolved && (
                <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <h2 className="text-sm font-semibold text-white">Object &amp; Version Actions</h2>
                  {resolved.read_only ? (
                    <p className="mt-2 text-xs text-amber-300">
                      Store {resolved.store} ({resolved.driver}) is read-only. Writes, deletes and commits are disabled.
                    </p>
                  ) : (
                    <div className="mt-3 grid gap-4 md:grid-cols-2">
                      <form
                        onSubmit={(e) => void handlePutObject(e)}
                        className="space-y-2 rounded-lg border border-slate-800 bg-slate-950/60 p-4"
                      >
                        <p className="text-xs font-semibold text-slate-300">Write Text Object</p>
                        <input
                          value={putPath}
                          onChange={(e) => setPutPath(e.target.value)}
                          placeholder={
                            statInfo?.kind === "file"
                              ? nav.uri
                              : nav.uri
                                ? `${nav.uri.replace(/\/$/, "")}/file.txt`
                                : "Logical URI of file"
                          }
                          className="w-full rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-xs text-white"
                        />
                        <textarea
                          rows={3}
                          value={putContent}
                          onChange={(e) => setPutContent(e.target.value)}
                          placeholder="File contents..."
                          className="w-full rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-xs text-white"
                        />
                        <div className="flex gap-2">
                          <button
                            type="submit"
                            className="rounded bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
                          >
                            Write Object
                          </button>
                          {statInfo?.kind === "file" && (
                            <button
                              type="button"
                              disabled={isFixedSelector}
                              onClick={() => void handleDeleteObject()}
                              className="rounded border border-rose-800 px-3 py-1.5 text-xs font-medium text-rose-300 hover:bg-rose-950 disabled:cursor-not-allowed disabled:opacity-50"
                            >
                              Delete Current File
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
                              placeholder={
                                isFixedSelector
                                  ? "Switch off fixed version to commit"
                                  : statInfo?.kind === "file"
                                    ? "Select a folder to commit"
                                    : "Commit message for current folder..."
                              }
                              className="flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs text-white disabled:opacity-50"
                            />
                            <button
                              type="submit"
                              disabled={isFixedSelector || statInfo?.kind === "file"}
                              className="rounded bg-emerald-700 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-600 disabled:cursor-not-allowed disabled:opacity-50"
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
                              className="min-w-40 flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-xs text-white"
                            />
                            <input
                              required
                              value={branchSource}
                              onChange={(e) => setBranchSource(e.target.value)}
                              placeholder="Source branch/commit"
                              className="w-36 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-xs text-white"
                            />
                            <button
                              type="submit"
                              className="rounded border border-slate-600 px-3 py-1.5 text-xs font-medium text-slate-200 hover:border-indigo-400"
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
                              placeholder="Source branch to merge"
                              className="w-40 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 font-mono text-xs text-white"
                            />
                            <input
                              value={mergeMsg}
                              onChange={(e) => setMergeMsg(e.target.value)}
                              placeholder="Merge message"
                              className="min-w-36 flex-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-xs text-white"
                            />
                            <button
                              type="submit"
                              disabled={isFixedSelector}
                              className="rounded border border-indigo-700 px-3 py-1.5 text-xs font-medium text-indigo-300 hover:bg-indigo-950 disabled:cursor-not-allowed disabled:opacity-50"
                            >
                              Merge
                            </button>
                          </form>
                        )}
                        {!resolved.supports_commits && !resolved.supports_branches && (
                          <p className="text-xs text-slate-400">
                            This store does not record commits or branches. Use a versioned object store or lakeFS for
                            commit history.
                          </p>
                        )}
                      </div>
                    </div>
                  )}
                </section>
              )}

              {nav.uri && (
                <ElementInspector
                  resource={nav.uri}
                  kind="uri"
                  showLineage
                  onAuthExpired={onAuthExpired}
                  onOpenRun={(runId) => onNavigate({ section: "evidence", q: runId })}
                />
              )}
            </div>
          </div>
        </div>
      )}

      {/* APPLICATIONS (app://) TAB */}
      {nav.tab === "apps" && (
        <div className="space-y-6">
          {appsError && (
            <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
              {appsError}
            </div>
          )}
          {appsNotice && (
            <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
              {appsNotice}
            </div>
          )}

          {appsData && !appsData.configured ? (
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
              No <span className="font-mono text-slate-200">app://</span> scheme is configured in the active catalog.
            </div>
          ) : (
            <div className="grid gap-6 lg:grid-cols-2">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <h2 className="text-sm font-semibold text-white">
                    Cataloged Applications ({appsData?.apps.length ?? 0})
                  </h2>
                  <button
                    type="button"
                    disabled={registeringTours}
                    onClick={() => void handleRegisterTours()}
                    className="rounded-lg border border-indigo-700 bg-indigo-950/60 px-3 py-1.5 text-xs font-medium text-indigo-200 hover:bg-indigo-900 disabled:cursor-not-allowed disabled:opacity-50"
                  >
                    {registeringTours ? "Registering..." : "Register Built-in Tours & Tutorials"}
                  </button>
                </div>
                <div className="mt-3 space-y-2">
                  {(appsData?.apps ?? [])
                    .filter(
                      (a) =>
                        !q ||
                        a.uri.toLowerCase().includes(q) ||
                        a.app.description.toLowerCase().includes(q) ||
                        a.app.owner.toLowerCase().includes(q) ||
                        (a.app.entrypoint || "").toLowerCase().includes(q),
                    )
                    .map((item) => (
                      <div key={item.uri} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs">
                        <div className="flex items-center justify-between gap-2">
                          <button
                            type="button"
                            onClick={() => void handleInspectApp(item.uri)}
                            className="break-all text-left font-mono font-semibold text-indigo-300 hover:underline"
                          >
                            {item.uri}
                          </button>
                          <div className="flex shrink-0 items-center gap-1.5">
                            {item.app.supports_online && (
                              <span className="rounded border border-emerald-800 bg-emerald-950/60 px-1.5 py-0.5 text-[10px] text-emerald-300">
                                --online
                              </span>
                            )}
                            <span className="rounded bg-slate-800 px-2 py-0.5 text-[11px] text-slate-300">
                              {item.app.kind}
                            </span>
                          </div>
                        </div>
                        <p className="mt-1 text-slate-300">{item.app.description}</p>
                        {item.app.entrypoint && (
                          <p className="mt-1 font-mono text-[11px] text-indigo-200/80">
                            entrypoint: {item.app.entrypoint}
                          </p>
                        )}
                        <div className="mt-1 font-mono text-[11px] text-slate-500">
                          owner: {item.app.owner || "—"} | sha256: {item.sha256.slice(0, 12)}
                          {item.app.default_experiment ? ` | default: ${item.app.default_experiment}` : ""}
                        </div>
                      </div>
                    ))}
                  {(appsData?.apps.length ?? 0) === 0 && (
                    <p className="text-xs text-slate-500">
                      No applications registered in catalog config yet. Create one using the form or register the built-in tours.
                    </p>
                  )}
                </div>
              </section>

              <form
                onSubmit={(e) => void handleSaveApp(e)}
                className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs"
              >
                <h2 className="text-sm font-semibold text-white">Register or Update Application</h2>
                <input
                  required
                  value={appUriForm}
                  onChange={(e) => setAppUriForm(e.target.value)}
                  placeholder="app://org/team/env/name"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <div className="grid grid-cols-2 gap-2">
                  <select
                    value={appKindForm}
                    onChange={(e) => setAppKindForm(e.target.value as "agent" | "eval" | "workflow" | "service")}
                    className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
                  >
                    <option value="agent">agent</option>
                    <option value="eval">eval</option>
                    <option value="workflow">workflow</option>
                    <option value="service">service</option>
                  </select>
                  <input
                    value={appOwnerForm}
                    onChange={(e) => setAppOwnerForm(e.target.value)}
                    placeholder="Owner (team or email)"
                    className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
                  />
                </div>
                <input
                  required
                  value={appDescForm}
                  onChange={(e) => setAppDescForm(e.target.value)}
                  placeholder="Short description of this application"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
                />
                <input
                  value={appDefaultExpForm}
                  onChange={(e) => setAppDefaultExpForm(e.target.value)}
                  placeholder="Optional default_experiment URI (steady-state baseline)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <textarea
                  rows={2}
                  value={appCanaryExpsForm}
                  onChange={(e) => setAppCanaryExpsForm(e.target.value)}
                  placeholder="Optional canary_experiments URIs (one per line)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <textarea
                  rows={2}
                  value={appExpsForm}
                  onChange={(e) => setAppExpsForm(e.target.value)}
                  placeholder="Linked eval or research experiment:// URIs (one per line)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <textarea
                  rows={2}
                  value={appAgentsForm}
                  onChange={(e) => setAppAgentsForm(e.target.value)}
                  placeholder="Default agent classes (one per line)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <input
                  value={appEntrypointForm}
                  onChange={(e) => setAppEntrypointForm(e.target.value)}
                  placeholder="Optional entrypoint (e.g. tours/provrun-tutorial/run.sh or runs/app.yaml)"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
                />
                <label className="flex items-center gap-2 text-slate-300">
                  <input
                    type="checkbox"
                    checked={appSupportsOnlineForm}
                    onChange={(e) => setAppSupportsOnlineForm(e.target.checked)}
                    className="rounded border-slate-600 bg-slate-950"
                  />
                  Supports online / live-service mode (<span className="font-mono">--online</span>)
                </label>
                <button
                  type="submit"
                  className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500"
                >
                  Save Application Config
                </button>
              </form>
            </div>
          )}

          {selectedApp && (
            <div className="space-y-4">
              <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div>
                    <h2 className="font-mono text-sm font-semibold text-white">{selectedApp.app.uri}</h2>
                    <p className="mt-1 font-mono text-[11px] text-indigo-300">
                      sha256: {selectedApp.app.sha256.slice(0, 16)}
                      {selectedApp.app.tenant ? ` | tenant: ${selectedApp.app.tenant}` : " | scope: shared"}
                    </p>
                  </div>
                  <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-300">
                    {selectedApp.app.app.kind}
                  </span>
                </div>
                <p className="mt-2 text-slate-300">{selectedApp.app.app.description}</p>
                <div className="mt-3 grid gap-3 sm:grid-cols-2">
                  <div>
                    <p className="font-semibold text-slate-400">Default Experiment (Baseline)</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">
                      {selectedApp.app.app.default_experiment || "none"}
                    </p>
                  </div>
                  <div>
                    <p className="font-semibold text-slate-400">Canary Experiments</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">
                      {(selectedApp.app.app.canary_experiments ?? []).length > 0
                        ? selectedApp.app.app.canary_experiments.join(", ")
                        : "none"}
                    </p>
                  </div>
                  <div>
                    <p className="font-semibold text-slate-400">Entrypoint</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">
                      {selectedApp.app.app.entrypoint || "none"}
                      {selectedApp.app.app.supports_online ? " (supports --online)" : ""}
                    </p>
                  </div>
                  <div>
                    <p className="font-semibold text-slate-400">Owner</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">{selectedApp.app.app.owner || "none"}</p>
                  </div>
                  <div>
                    <p className="font-semibold text-slate-400">Linked Experiments</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">
                      {selectedApp.app.app.experiments.length > 0
                        ? selectedApp.app.app.experiments.join(", ")
                        : "none"}
                    </p>
                  </div>
                  <div>
                    <p className="font-semibold text-slate-400">Linked Agents</p>
                    <p className="mt-1 font-mono text-[11px] text-slate-300">
                      {selectedApp.app.app.agents.length > 0 ? selectedApp.app.app.agents.join(", ") : "none"}
                    </p>
                  </div>
                </div>
                {selectedApp.commits.length > 0 && (
                  <div className="mt-3 border-t border-slate-800 pt-3">
                    <p className="font-semibold text-slate-400">Recent Commits ({selectedApp.commits.length})</p>
                    <ul className="mt-1.5 space-y-1 font-mono text-[11px] text-slate-300">
                      {selectedApp.commits.slice(0, 5).map((c) => (
                        <li key={c.id}>
                          {c.id.slice(0, 12)} &mdash; {c.message || "(no message)"} ({c.time})
                        </li>
                      ))}
                    </ul>
                  </div>
                )}
              </section>
              <ElementInspector
                resource={selectedApp.app.uri}
                kind="uri"
                showLineage
                onAuthExpired={onAuthExpired}
                onOpenRun={(runId) => onNavigate({ section: "evidence", q: runId })}
              />
            </div>
          )}
        </div>
      )}

      {/* CONFIG (SYSTEMS) TAB — SECONDARY VIEW */}
      {nav.tab === "config" && (
        <div className="space-y-6">
          <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-slate-800 bg-slate-900/80 px-5 py-3 text-xs text-slate-300">
            <div>
              <span className="font-semibold text-white">Systems Catalog Configuration</span>
              <span className="ml-2 text-slate-400">
                ({formatBackendLabel(config?.backend, config?.location)} &middot;{" "}
                {config?.writable ? "writable" : "read-only"})
              </span>
            </div>
            {config && config.tenants.length > 0 && (
              <div className="flex items-center gap-2 text-slate-400">
                <span>Tenant view:</span>
                <select
                  value={tenantFilter}
                  onChange={(e) => setTenantFilter(e.target.value)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-white"
                >
                  <option value="">Admin (all tenants)</option>
                  {config.tenants.map((t) => (
                    <option key={t} value={t}>
                      {t}
                    </option>
                  ))}
                </select>
              </div>
            )}
          </div>

          {configError && (
            <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
              {configError}
            </div>
          )}
          {configNotice && (
            <div className="rounded-lg border border-emerald-800 bg-emerald-950/60 px-4 py-3 text-sm text-emerald-200">
              {configNotice}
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
                  onClick={() => void confirmDeleteConfigElement()}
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

          <div className="grid gap-6 lg:grid-cols-2">
            {/* Stores */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Stores ({config?.stores.length ?? 0})</h2>
              <div className="mt-3 space-y-2">
                {(config?.stores ?? [])
                  .filter((s) => !q || s.name.toLowerCase().includes(q) || s.driver.toLowerCase().includes(q))
                  .map((s) => (
                    <div
                      key={s.name}
                      className="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                    >
                      <div>
                        <button
                          type="button"
                          onClick={() => setSelectedConfigEl({ resource: s.name, kind: "store" })}
                          className="font-mono font-semibold text-indigo-300 hover:underline"
                        >
                          {s.name}
                        </button>
                        <span className="ml-2 rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-slate-300">
                          {s.driver}
                        </span>
                        {s.read_only && (
                          <span className="ml-1 rounded bg-amber-950/70 px-1.5 py-0.5 text-[11px] text-amber-300">
                            read-only
                          </span>
                        )}
                        {s.supports_commits && (
                          <span className="ml-1 rounded bg-emerald-950/70 px-1.5 py-0.5 text-[11px] text-emerald-300">
                            commits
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

            {/* Schemes */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Schemes ({config?.schemes.length ?? 0})</h2>
              <div className="mt-3 space-y-2">
                {(config?.schemes ?? [])
                  .filter((sc) => !q || sc.name.toLowerCase().includes(q) || sc.target.toLowerCase().includes(q))
                  .map((sc) => (
                    <div
                      key={sc.name}
                      className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                    >
                      <div className="min-w-0">
                        <button
                          type="button"
                          onClick={() => setSelectedConfigEl({ resource: sc.name, kind: "scheme" })}
                          className="font-mono font-semibold text-indigo-300 hover:underline"
                        >
                          {sc.name}://{sc.parts.join("/")}
                        </button>
                        <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {sc.target}</p>
                        {sc.tenant && <p className="mt-0.5 text-[11px] text-slate-500">tenant part: {sc.tenant}</p>}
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
                {(config?.schemes.length ?? 0) === 0 && (
                  <p className="text-xs text-slate-500">No schemes configured in this view.</p>
                )}
              </div>
            </section>

            {/* Entries */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Entries ({config?.entries.length ?? 0})</h2>
              <div className="mt-3 space-y-2">
                {(config?.entries ?? [])
                  .filter((en) => !q || en.prefix.toLowerCase().includes(q) || en.target.toLowerCase().includes(q))
                  .map((en) => (
                    <div
                      key={en.prefix}
                      className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                    >
                      <div className="min-w-0">
                        <button
                          type="button"
                          onClick={() => setSelectedConfigEl({ resource: en.prefix, kind: "entry" })}
                          className="break-all font-mono font-semibold text-indigo-300 hover:underline"
                        >
                          {en.prefix}
                        </button>
                        <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {en.target}</p>
                      </div>
                      <div className="flex shrink-0 gap-1.5">
                        <button
                          type="button"
                          onClick={() => openInBrowser(en.prefix)}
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
                {(config?.entries.length ?? 0) === 0 && (
                  <p className="text-xs text-slate-500">No explicit entries configured.</p>
                )}
              </div>
            </section>

            {/* Stages */}
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Stages ({config?.stages.length ?? 0})</h2>
              <div className="mt-3 space-y-2">
                {(config?.stages ?? [])
                  .filter((st) => !q || st.uri.toLowerCase().includes(q) || st.stage.toLowerCase().includes(q))
                  .map((st) => (
                    <div
                      key={`${st.uri}::${st.stage}`}
                      className="flex items-start justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs"
                    >
                      <div className="min-w-0">
                        <button
                          type="button"
                          onClick={() => setSelectedConfigEl({ resource: st.uri, kind: "stage" })}
                          className="break-all font-mono font-semibold text-indigo-300 hover:underline"
                        >
                          {st.uri}?at=stage:{st.stage}
                        </button>
                        <p className="mt-1 break-all font-mono text-[11px] text-slate-400">&rarr; {st.target}</p>
                      </div>
                      <div className="flex shrink-0 gap-1.5">
                        <button
                          type="button"
                          onClick={() => openInBrowser(`${st.uri}?at=stage:${st.stage}`)}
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
                {(config?.stages.length ?? 0) === 0 && (
                  <p className="text-xs text-slate-500">No stages configured.</p>
                )}
              </div>
            </section>
          </div>

          {config?.writable && (
            <form
              onSubmit={(e) => void handleAddConfigElement(e)}
              className="rounded-xl border border-slate-800 bg-slate-900 p-5"
            >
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
                  placeholder={
                    addKind === "entry"
                      ? "Prefix (e.g. files://acme/reports)"
                      : addKind === "stage"
                        ? "Logical URI"
                        : addKind === "scheme"
                          ? "Scheme name (e.g. reports)"
                          : "Store name (e.g. s3-team)"
                  }
                  className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-xs text-white"
                />
                {addKind === "stage" && (
                  <input
                    required
                    value={addStageName}
                    onChange={(e) => setAddStageName(e.target.value)}
                    placeholder="Stage name (e.g. prod)"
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
                  placeholder={addKind === "store" ? "Optional endpoint_url" : "Target URI or commit:..."}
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

          {selectedConfigEl && (
            <ElementInspector
              resource={selectedConfigEl.resource}
              kind={selectedConfigEl.kind}
              showLineage={selectedConfigEl.kind === "entry" || selectedConfigEl.kind === "stage"}
              onAuthExpired={onAuthExpired}
            />
          )}
        </div>
      )}
    </div>
  );
}
