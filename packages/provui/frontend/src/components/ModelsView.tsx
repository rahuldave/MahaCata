import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { ApiError, fetchModels, saveModel, showModel } from "../api";
import type { ModelShowResponse, ModelsListResponse, RegistryPermissionsMatrix, RegistryRunRow } from "../types";
import { modelUriToPath, runPath } from "../urlState";
import { HelpTip } from "./HelpTip";

interface ModelsViewProps {
  modelUri: string | null;
  initialTab: string;
  versionAt: string;
  initialProvider: string;
  initialEnv: string;
  defaultOrg: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const PROVIDERS = ["anthropic", "openai", "azure-foundry", "aws-bedrock", "gcp-vertex", "local"] as const;
const ENDPOINT_KINDS = ["direct", "azure_foundry", "bedrock", "vertex", "openai_compatible"] as const;
const BACKENDS = ["litellm", "pydantic-ai"] as const;
const CRED_PREFIXES = ["env:", "vault:", "role:"] as const;

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] ?? uri;
}

function formatPrice(val: number | undefined): string {
  if (typeof val !== "number" || !Number.isFinite(val)) return "—";
  return `$${val.toFixed(val < 0.1 ? 3 : 2)}`;
}

function PermissionsTable({ matrix }: { matrix: RegistryPermissionsMatrix }) {
  return (
    <div className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 className="text-sm font-semibold text-white">Effective Permissions</h2>
          <p className="mt-0.5 font-mono text-[11px] text-slate-400">
            resource: {matrix.resource} &middot; broker: {matrix.broker} &middot; {matrix.read_only ? "read-only" : "writable"}
          </p>
        </div>
      </div>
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
                      row.decision === "grant"
                        ? "bg-emerald-950/70 text-emerald-300"
                        : "bg-rose-950/70 text-rose-300"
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
  onNavigate: (path: string) => void;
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

export function ModelsView({
  modelUri,
  initialTab,
  versionAt,
  initialProvider,
  initialEnv,
  defaultOrg,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: ModelsViewProps) {
  const [listData, setListData] = useState<ModelsListResponse | null>(null);
  const [detail, setDetail] = useState<ModelShowResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [providerFilter, setProviderFilter] = useState(initialProvider);
  const [envFilter, setEnvFilter] = useState(initialEnv);
  const [activeTab, setActiveTab] = useState(initialTab || "overview");
  const [showCreate, setShowCreate] = useState(false);

  // Editor state (shared for create and detail edit)
  const [editorMode, setEditorMode] = useState<"structured" | "yaml">("structured");
  const [formUri, setFormUri] = useState(`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`);
  const [formProvider, setFormProvider] = useState<string>("openai");
  const [formModelId, setFormModelId] = useState("gpt-4o-mini-2024-07-18");
  const [formBackend, setFormBackend] = useState<string>("litellm");
  const [formEpKind, setFormEpKind] = useState<string>("direct");
  const [formBaseUrl, setFormBaseUrl] = useState("");
  const [formRegion, setFormRegion] = useState("");
  const [formDeployment, setFormDeployment] = useState("");
  const [formCredRef, setFormCredRef] = useState("env:OPENAI_API_KEY");
  const [formMaxCtx, setFormMaxCtx] = useState("128000");
  const [formMaxOut, setFormMaxOut] = useState("16384");
  const [formPriceIn, setFormPriceIn] = useState("0.15");
  const [formPriceCached, setFormPriceCached] = useState("0.075");
  const [formPriceOut, setFormPriceOut] = useState("0.60");
  const [formAllowedEnvs, setFormAllowedEnvs] = useState("dev, staging");
  const [formClassMax, setFormClassMax] = useState("confidential");
  const [formRawYaml, setFormRawYaml] = useState("");
  const [formMessage, setFormMessage] = useState("commit model manifest");
  const [saving, setSaving] = useState(false);
  const listSeqRef = useRef(0);
  const detailSeqRef = useRef(0);

  useEffect(() => {
    setActiveTab(initialTab || "overview");
  }, [initialTab]);

  useEffect(() => {
    setProviderFilter(initialProvider);
  }, [initialProvider]);

  useEffect(() => {
    setEnvFilter(initialEnv);
  }, [initialEnv]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load models.");
    },
    [onAuthExpired],
  );

  const loadList = useCallback(async () => {
    const seq = ++listSeqRef.current;
    setLoading(true);
    setError(null);
    try {
      const res = await fetchModels({
        provider: providerFilter || undefined,
        env: envFilter || undefined,
        q: searchQuery || undefined,
      });
      if (listSeqRef.current !== seq) return;
      setListData(res);
    } catch (err) {
      if (listSeqRef.current !== seq) return;
      handleApiError(err);
    } finally {
      if (listSeqRef.current === seq) {
        setLoading(false);
      }
    }
  }, [providerFilter, envFilter, searchQuery, handleApiError]);

  const loadDetail = useCallback(async () => {
    if (!modelUri) return;
    const seq = ++detailSeqRef.current;
    setLoading(true);
    setError(null);
    setDetail(null);
    try {
      const target = versionAt ? `${modelUri}?at=${versionAt}` : modelUri;
      const res = await showModel(target);
      if (detailSeqRef.current !== seq) return;
      setDetail(res);
      setFormUri(res.uri);
      setFormRawYaml(res.raw_yaml);
      if (res.model) {
        setFormProvider(res.model.provider);
        setFormModelId(res.model.pinned_model_id);
        setFormBackend(res.model.backend);
        setFormEpKind(res.model.endpoint.kind);
        setFormBaseUrl(res.model.endpoint.base_url ?? "");
        setFormRegion(res.model.endpoint.region ?? "");
        setFormDeployment(res.model.endpoint.deployment_name ?? "");
        setFormCredRef(res.model.endpoint.credential_ref ?? "");
        setFormMaxCtx(res.model.limits.max_context_tokens != null ? String(res.model.limits.max_context_tokens) : "");
        setFormMaxOut(res.model.limits.max_output_tokens != null ? String(res.model.limits.max_output_tokens) : "");
        setFormPriceIn(res.model.pricing_usd_per_1m.input != null ? String(res.model.pricing_usd_per_1m.input) : "");
        setFormPriceCached(
          res.model.pricing_usd_per_1m.cached_input != null ? String(res.model.pricing_usd_per_1m.cached_input) : "",
        );
        setFormPriceOut(res.model.pricing_usd_per_1m.output != null ? String(res.model.pricing_usd_per_1m.output) : "");
        setFormAllowedEnvs(res.model.allowed_envs.join(", "));
        setFormClassMax(res.model.data_classification_max ?? "");
      }
    } catch (err) {
      if (detailSeqRef.current !== seq) return;
      setDetail(null);
      handleApiError(err);
    } finally {
      if (detailSeqRef.current === seq) {
        setLoading(false);
      }
    }
  }, [modelUri, versionAt, handleApiError]);

  const resetCreateForm = useCallback(() => {
    setEditorMode("structured");
    setFormUri(`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`);
    setFormProvider("openai");
    setFormModelId("gpt-4o-mini-2024-07-18");
    setFormBackend("litellm");
    setFormEpKind("direct");
    setFormBaseUrl("");
    setFormRegion("");
    setFormDeployment("");
    setFormCredRef("env:OPENAI_API_KEY");
    setFormMaxCtx("128000");
    setFormMaxOut("16384");
    setFormPriceIn("0.15");
    setFormPriceCached("0.075");
    setFormPriceOut("0.60");
    setFormAllowedEnvs("dev, staging");
    setFormClassMax("confidential");
    setFormRawYaml("");
    setFormMessage("commit model manifest");
  }, [defaultOrg]);

  useEffect(() => {
    if (modelUri) {
      setShowCreate(false);
      void loadDetail();
    } else {
      setDetail(null);
      resetCreateForm();
      void loadList();
    }
  }, [modelUri, loadDetail, loadList, resetCreateForm]);

  const copyUri = (text: string) => {
    if (navigator.clipboard) {
      void navigator.clipboard.writeText(text);
      setNotice(`Copied ${text}`);
    }
  };

  const buildSpecFromForm = (preserveExisting: boolean): Record<string, unknown> => {
    const cred = formCredRef.trim();
    if (cred && !CRED_PREFIXES.some((p) => cred.startsWith(p))) {
      throw new Error("credential_ref must start with env:, vault:, or role: (never paste raw API keys).");
    }
    const existing = preserveExisting ? detail?.model : null;
    const limits: Record<string, number> = { ...(existing?.limits ?? {}) };
    if (formMaxCtx.trim()) limits.max_context_tokens = Number(formMaxCtx.trim());
    else delete limits.max_context_tokens;
    if (formMaxOut.trim()) limits.max_output_tokens = Number(formMaxOut.trim());
    else delete limits.max_output_tokens;
    const pricing: Record<string, number> = { ...(existing?.pricing_usd_per_1m ?? {}) };
    if (formPriceIn.trim()) pricing.input = Number(formPriceIn.trim());
    else delete pricing.input;
    if (formPriceCached.trim()) pricing.cached_input = Number(formPriceCached.trim());
    else delete pricing.cached_input;
    if (formPriceOut.trim()) pricing.output = Number(formPriceOut.trim());
    else delete pricing.output;
    const allowedEnvs = formAllowedEnvs
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    return {
      provider: formProvider,
      pinned_model_id: formModelId.trim(),
      backend: formBackend,
      endpoint: {
        kind: formEpKind,
        base_url: formBaseUrl.trim() || null,
        region: formRegion.trim() || null,
        deployment_name: formDeployment.trim() || null,
        api_version: existing?.endpoint.api_version ?? null,
        credential_ref: cred || null,
      },
      limits,
      pricing_usd_per_1m: pricing,
      policy: {
        allowed_envs: allowedEnvs,
        data_classification_max: formClassMax.trim() || null,
      },
    };
  };

  const handleSave = async (e: FormEvent, isCreate: boolean) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      const targetUri = isCreate ? formUri.trim() : (modelUri ?? formUri.trim());
      const res =
        editorMode === "yaml" && !isCreate
          ? await saveModel({ uri: targetUri, yaml: formRawYaml, message: formMessage.trim() || "update model" })
          : await saveModel({
              uri: targetUri,
              spec: buildSpecFromForm(!isCreate),
              message: formMessage.trim() || "commit model",
            });
      setNotice(`Committed ${res.uri} (${res.pinned})`);
      if (isCreate) {
        setShowCreate(false);
        onNavigate(modelUriToPath(res.uri));
      } else {
        await loadDetail();
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  // DETAIL VIEW (/models/{org}/{domain}/{env}/{provider}/{name})
  if (modelUri) {
    const m = detail?.model;
    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Model Registry</p>
            <h1 className="mt-1 text-2xl font-semibold text-white">{shortName(modelUri)}</h1>
            <p className="mt-1 font-mono text-xs text-slate-400">{detail?.pinned || modelUri}</p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {(detail?.commits.length ?? 0) > 0 && (
              <select
                aria-label="Model version"
                value={versionAt}
                onChange={(e) => onNavigate(modelUriToPath(modelUri, { tab: activeTab, at: e.target.value }))}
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
              onClick={() => copyUri(detail?.pinned || modelUri)}
              className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 hover:border-slate-500"
            >
              Copy URI
            </button>
            <button
              type="button"
              onClick={() => {
                setActiveTab("yaml");
                onNavigate(modelUriToPath(modelUri, { tab: "yaml", at: versionAt }));
              }}
              className="rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-indigo-500"
            >
              Edit Manifest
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
        {detail && !detail.valid && (
          <div className="rounded-lg border border-amber-700 bg-amber-950/60 px-4 py-3 text-xs text-amber-200">
            Manifest validation error: {detail.error}
          </div>
        )}

        <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
          {(["overview", "yaml", "runs", "permissions"] as const).map((tab) => (
            <button
              key={tab}
              role="tab"
              aria-selected={activeTab === tab}
              type="button"
              onClick={() => {
                setActiveTab(tab);
                onNavigate(modelUriToPath(modelUri, { tab, at: versionAt }));
              }}
              className={`rounded-lg px-3.5 py-1.5 font-medium capitalize transition ${
                activeTab === tab
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
              }`}
            >
              {tab === "yaml" ? "Manifest Editor" : tab}
            </button>
          ))}
        </div>

        {loading && !detail && <p className="text-sm text-slate-400">Loading model manifest...</p>}

        {detail && activeTab === "overview" && (
          <div className="grid gap-4 md:grid-cols-2">
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-2">
              <h2 className="text-sm font-semibold text-white">
                Serving Endpoint
                <HelpTip
                  title="Serving Endpoint"
                  body="Binds this logical model:// manifest to a provider, pinned model snapshot ID, backend adapter, and credential reference (never a raw secret)."
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <div className="grid grid-cols-2 gap-2 text-slate-300">
                <span className="text-slate-400">Provider</span>
                <span className="font-mono">{m?.provider ?? "—"}</span>
                <span className="text-slate-400">Pinned Model ID</span>
                <span className="font-mono text-indigo-300">{m?.pinned_model_id ?? "—"}</span>
                <span className="text-slate-400">Backend</span>
                <span className="font-mono">{m?.backend ?? "—"}</span>
                <span className="text-slate-400">Endpoint Kind</span>
                <span className="font-mono">{m?.endpoint.kind ?? "—"}</span>
                <span className="text-slate-400">Base URL</span>
                <span className="font-mono break-all">{m?.endpoint.base_url ?? "default"}</span>
                <span className="text-slate-400">Region / Deployment</span>
                <span className="font-mono">
                  {[m?.endpoint.region, m?.endpoint.deployment_name].filter(Boolean).join(" / ") || "—"}
                </span>
                <span className="text-slate-400">Credential Ref</span>
                <span className="rounded bg-emerald-950/70 px-2 py-0.5 font-mono text-emerald-300 w-fit">
                  {m?.endpoint.credential_ref ?? "none"}
                </span>
              </div>
            </section>

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-2">
              <h2 className="text-sm font-semibold text-white">
                Pricing &amp; Observed Spend
                <HelpTip
                  title="Pricing & Spend"
                  body="Per-million token rates configured on model.yaml paired with actual token usage and USD spend observed across runs."
                  docPath="provui.html"
                />
              </h2>
              <div className="grid grid-cols-2 gap-2 text-slate-300">
                <span className="text-slate-400">Input / 1M</span>
                <span className="font-mono">{formatPrice(m?.pricing_usd_per_1m.input)}</span>
                <span className="text-slate-400">Cached Input / 1M</span>
                <span className="font-mono">{formatPrice(m?.pricing_usd_per_1m.cached_input)}</span>
                <span className="text-slate-400">Output / 1M</span>
                <span className="font-mono">{formatPrice(m?.pricing_usd_per_1m.output)}</span>
                <span className="text-slate-400">Observed Runs</span>
                <span className="font-mono">{detail.usage.run_count}</span>
                <span className="text-slate-400">Observed Spend</span>
                <span className="font-mono text-emerald-300">${detail.usage.cost_usd.toFixed(4)}</span>
                <span className="text-slate-400">Tokens (in / out / cached)</span>
                <span className="font-mono">
                  {detail.usage.input_tokens.toLocaleString()} / {detail.usage.output_tokens.toLocaleString()} /{" "}
                  {detail.usage.cached_tokens.toLocaleString()}
                </span>
              </div>
            </section>

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-2">
              <h2 className="text-sm font-semibold text-white">Limits</h2>
              <div className="grid grid-cols-2 gap-2 text-slate-300">
                {Object.entries(m?.limits ?? {}).length === 0 ? (
                  <span className="text-slate-500 col-span-2">No explicit limits configured.</span>
                ) : (
                  Object.entries(m?.limits ?? {}).map(([k, v]) => (
                    <div key={k} className="contents">
                      <span className="text-slate-400">{k}</span>
                      <span className="font-mono">{v.toLocaleString()}</span>
                    </div>
                  ))
                )}
              </div>
            </section>

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs space-y-2">
              <h2 className="text-sm font-semibold text-white">
                Governance Policy
                <HelpTip
                  title="Model Governance Policy"
                  body="Allowed environments and maximum data classification enforced before provrun executes a run against this model."
                  docPath="nouns-and-uris.html"
                />
              </h2>
              <div className="space-y-2">
                <div>
                  <span className="text-slate-400">Allowed Environments:</span>
                  <div className="mt-1 flex flex-wrap gap-1.5">
                    {(m?.allowed_envs.length ?? 0) === 0 ? (
                      <span className="rounded bg-slate-800 px-2 py-0.5 text-slate-300">all</span>
                    ) : (
                      (m?.allowed_envs ?? []).map((e) => (
                        <span key={e} className="rounded bg-indigo-950/70 px-2 py-0.5 font-mono text-indigo-300">
                          {e}
                        </span>
                      ))
                    )}
                  </div>
                </div>
                <div>
                  <span className="text-slate-400">Max Data Classification: </span>
                  <span className="rounded bg-amber-950/70 px-2 py-0.5 font-mono text-amber-200">
                    {m?.data_classification_max ?? "unspecified"}
                  </span>
                </div>
                <p className="font-mono text-[11px] text-slate-500">sha256: {detail.sha256.slice(0, 16)}</p>
              </div>
            </section>
          </div>
        )}

        {detail && activeTab === "yaml" && (
          <form onSubmit={(e) => void handleSave(e, false)} className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h2 className="text-sm font-semibold text-white">Edit model.yaml</h2>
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
              <div className="grid gap-3 sm:grid-cols-2">
                <label className="space-y-1">
                  <span className="text-slate-400">Provider</span>
                  <select
                    value={formProvider}
                    onChange={(e) => setFormProvider(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
                  >
                    {PROVIDERS.map((p) => (
                      <option key={p} value={p}>
                        {p}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Pinned Model ID</span>
                  <input
                    required
                    value={formModelId}
                    onChange={(e) => setFormModelId(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Backend</span>
                  <select
                    value={formBackend}
                    onChange={(e) => setFormBackend(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
                  >
                    {BACKENDS.map((b) => (
                      <option key={b} value={b}>
                        {b}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Endpoint Kind</span>
                  <select
                    value={formEpKind}
                    onChange={(e) => setFormEpKind(e.target.value)}
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
                  >
                    {ENDPOINT_KINDS.map((k) => (
                      <option key={k} value={k}>
                        {k}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Credential Ref (env: / vault: / role:)</span>
                  <input
                    value={formCredRef}
                    onChange={(e) => setFormCredRef(e.target.value)}
                    placeholder="env:OPENAI_API_KEY"
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Base URL (optional http/https)</span>
                  <input
                    value={formBaseUrl}
                    onChange={(e) => setFormBaseUrl(e.target.value)}
                    placeholder="https://api.example.com/v1"
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Input / Cached / Output USD per 1M</span>
                  <div className="grid grid-cols-3 gap-1.5">
                    <input
                      value={formPriceIn}
                      onChange={(e) => setFormPriceIn(e.target.value)}
                      placeholder="input"
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-white"
                    />
                    <input
                      value={formPriceCached}
                      onChange={(e) => setFormPriceCached(e.target.value)}
                      placeholder="cached"
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-white"
                    />
                    <input
                      value={formPriceOut}
                      onChange={(e) => setFormPriceOut(e.target.value)}
                      placeholder="output"
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-white"
                    />
                  </div>
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Limits (max_context / max_output)</span>
                  <div className="grid grid-cols-2 gap-1.5">
                    <input
                      value={formMaxCtx}
                      onChange={(e) => setFormMaxCtx(e.target.value)}
                      placeholder="128000"
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-white"
                    />
                    <input
                      value={formMaxOut}
                      onChange={(e) => setFormMaxOut(e.target.value)}
                      placeholder="16384"
                      className="rounded border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-white"
                    />
                  </div>
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Allowed Environments (comma-separated)</span>
                  <input
                    value={formAllowedEnvs}
                    onChange={(e) => setFormAllowedEnvs(e.target.value)}
                    placeholder="dev, staging, prod"
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
                  />
                </label>
                <label className="space-y-1">
                  <span className="text-slate-400">Max Data Classification</span>
                  <input
                    value={formClassMax}
                    onChange={(e) => setFormClassMax(e.target.value)}
                    placeholder="confidential"
                    className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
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
                {saving ? "Committing..." : "Commit Model"}
              </button>
            </div>
          </form>
        )}

        {detail && activeTab === "runs" && (
          <div className="space-y-4">
            <RunsTable
              title="Exact model:// URI Matches"
              subtitle="Runs that explicitly resolved this logical model:// URI."
              runs={detail.runs.exact_uri}
              onNavigate={onNavigate}
            />
            <RunsTable
              title="Scoped pinned_model_id Matches"
              subtitle="Bare-model runs in the same org and env matching this manifest's pinned_model_id."
              runs={detail.runs.pinned_model_id}
              onNavigate={onNavigate}
            />
          </div>
        )}

        {detail && activeTab === "permissions" && <PermissionsTable matrix={detail.permissions} />}
      </div>
    );
  }

  // INDEX VIEW (/models)
  const models = listData?.models ?? [];
  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Registries</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Models ({models.length})
            <HelpTip
              title="Model Registry"
              body="Versioned model.yaml manifests separating logical model URIs from serving endpoints, pinned snapshots, pricing, and environment rules."
              uri="model://org/domain/env/provider/name"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Versioned <span className="font-mono text-indigo-300">model.yaml</span> serving manifests with offline USD
            prices, environment policies and observed spend.
          </p>
        </div>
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
          {showCreate ? "Close Drawer" : "+ Register Model"}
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

      {showCreate && (
        <form onSubmit={(e) => void handleSave(e, true)} className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
          <h2 className="text-sm font-semibold text-white">Register Model Manifest</h2>
          <label className="block space-y-1">
            <span className="text-slate-400">Logical model:// URI</span>
            <input
              required
              value={formUri}
              onChange={(e) => setFormUri(e.target.value)}
              placeholder={`model://${defaultOrg}/eval/dev/openai/gpt-4o-mini`}
              className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
          </label>
          <div className="grid gap-3 sm:grid-cols-3">
            <select
              value={formProvider}
              onChange={(e) => setFormProvider(e.target.value)}
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 text-white"
            >
              {PROVIDERS.map((p) => (
                <option key={p} value={p}>
                  {p}
                </option>
              ))}
            </select>
            <input
              required
              value={formModelId}
              onChange={(e) => setFormModelId(e.target.value)}
              placeholder="pinned_model_id"
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
            <input
              value={formCredRef}
              onChange={(e) => setFormCredRef(e.target.value)}
              placeholder="env:OPENAI_API_KEY"
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
          </div>
          <div className="grid gap-3 sm:grid-cols-3">
            <input
              value={formPriceIn}
              onChange={(e) => setFormPriceIn(e.target.value)}
              placeholder="Input USD/1M"
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
            <input
              value={formPriceOut}
              onChange={(e) => setFormPriceOut(e.target.value)}
              placeholder="Output USD/1M"
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
            <input
              value={formAllowedEnvs}
              onChange={(e) => setFormAllowedEnvs(e.target.value)}
              placeholder="Allowed envs (dev, prod)"
              className="rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
            />
          </div>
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
              {saving ? "Saving..." : "Commit Model"}
            </button>
          </div>
        </form>
      )}

      <div className="flex flex-wrap items-center gap-2 text-xs">
        <select
          aria-label="Filter by provider"
          value={providerFilter}
          onChange={(e) => {
            const nextProvider = e.target.value;
            setProviderFilter(nextProvider);
            const params = new URLSearchParams();
            if (nextProvider) params.set("provider", nextProvider);
            if (envFilter) params.set("env", envFilter);
            const qs = params.toString();
            onNavigate(qs ? `/models?${qs}` : "/models", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All providers</option>
          {PROVIDERS.map((p) => (
            <option key={p} value={p}>
              {p}
            </option>
          ))}
        </select>
        <input
          value={envFilter}
          onChange={(e) => {
            const nextEnv = e.target.value;
            setEnvFilter(nextEnv);
            const params = new URLSearchParams();
            if (providerFilter) params.set("provider", providerFilter);
            if (nextEnv) params.set("env", nextEnv);
            const qs = params.toString();
            onNavigate(qs ? `/models?${qs}` : "/models", { replace: true });
          }}
          placeholder="Filter env (e.g. prod)"
          className="w-40 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200 placeholder-slate-500"
        />
        <button
          type="button"
          onClick={() => void loadList()}
          className="rounded-lg border border-slate-700 px-3 py-1.5 text-slate-300 hover:border-slate-500"
        >
          Refresh
        </button>
      </div>

      {loading && !listData ? (
        <p className="text-sm text-slate-400">Loading models...</p>
      ) : models.length === 0 ? (
        <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No model manifests match the active filter.
        </p>
      ) : (
        <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
          <table className="min-w-full divide-y divide-slate-800 text-left text-xs">
            <thead className="bg-slate-900/90 uppercase text-slate-400">
              <tr>
                <th className="px-3 py-2.5">Model URI</th>
                <th className="px-3 py-2.5">Provider / Snapshot</th>
                <th className="px-3 py-2.5">Pricing (in / cached / out)</th>
                <th className="px-3 py-2.5">Allowed Envs &amp; Class</th>
                <th className="px-3 py-2.5">Runs / Spend</th>
                <th className="px-3 py-2.5">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {models.map((item) => (
                <tr key={item.uri} className="hover:bg-slate-800/40">
                  <td className="px-3 py-2.5">
                    <button
                      type="button"
                      onClick={() => onNavigate(modelUriToPath(item.uri))}
                      className="text-left font-mono text-indigo-300 hover:underline"
                    >
                      {item.uri}
                    </button>
                    {!item.valid && <p className="mt-0.5 text-[11px] text-amber-300">{item.error}</p>}
                  </td>
                  <td className="px-3 py-2.5">
                    <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[11px] text-slate-200">
                      {item.provider ?? "?"}
                    </span>
                    <p className="mt-1 font-mono text-[11px] text-slate-400">{item.pinned_model_id ?? "—"}</p>
                  </td>
                  <td className="px-3 py-2.5 font-mono text-slate-300">
                    {formatPrice(item.pricing_usd_per_1m.input)} / {formatPrice(item.pricing_usd_per_1m.cached_input)} /{" "}
                    {formatPrice(item.pricing_usd_per_1m.output)}
                  </td>
                  <td className="px-3 py-2.5">
                    <div className="flex flex-wrap gap-1">
                      {item.allowed_envs.map((e) => (
                        <span key={e} className="rounded bg-indigo-950/70 px-1.5 py-0.5 font-mono text-[10px] text-indigo-300">
                          {e}
                        </span>
                      ))}
                      {item.data_classification_max && (
                        <span className="rounded bg-amber-950/70 px-1.5 py-0.5 font-mono text-[10px] text-amber-200">
                          {item.data_classification_max}
                        </span>
                      )}
                    </div>
                  </td>
                  <td className="px-3 py-2.5 font-mono text-slate-300">
                    {item.run_count} runs &middot; ${item.cost_usd.toFixed(4)}
                  </td>
                  <td className="px-3 py-2.5">
                    <button
                      type="button"
                      onClick={() => copyUri(item.uri)}
                      className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:border-slate-500"
                    >
                      Copy URI
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
