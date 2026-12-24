import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { ApiError, fetchProfiles, previewProfile, saveProfile, showProfile } from "../api";
import type { ProfilePreviewResponse, ProfileShowResponse, ProfilesListResponse } from "../types";
import { profileUriToPath, runPath, userAppUriToPath } from "../urlState";
import { HelpTip } from "./HelpTip";

interface ProfilesViewProps {
  profileUri: string | null;
  initialTab: string;
  versionAt: string;
  initialStatus: string;
  initialLevel: string;
  defaultOrg: string;
  searchQuery: string;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onAuthExpired: () => void;
}

const LIFECYCLE_STATUSES = ["base_profile", "draft", "approved", "deprecated"] as const;
const AUTHORITY_LEVELS = [
  "L0_RETRIEVE",
  "L1_DRAFT",
  "L2_RECOMMEND",
  "L3_LOW_RISK_ACTION",
  "L4_APPROVED_HIGH_IMPACT_ACTION",
  "L5_AUTONOMOUS_HIGH_IMPACT",
] as const;

function shortName(uri: string): string {
  const segs = uri.split("?", 1)[0].split("/").filter(Boolean);
  return segs[segs.length - 1] ?? uri;
}

function getNestedValue(doc: Record<string, unknown> | undefined, path: string): unknown {
  if (!doc) return undefined;
  const parts = path.split(".");
  let cur: unknown = doc;
  for (const p of parts) {
    if (cur && typeof cur === "object" && p in (cur as Record<string, unknown>)) {
      cur = (cur as Record<string, unknown>)[p];
    } else {
      return undefined;
    }
  }
  return cur;
}

function originPillClass(origin: string): string {
  if (origin === "overridden") return "bg-amber-950/70 text-amber-300 border-amber-800";
  if (origin === "added") return "bg-emerald-950/70 text-emerald-300 border-emerald-800";
  return "bg-slate-800 text-slate-300 border-slate-700";
}

export function ProfilesView({
  profileUri,
  initialTab,
  versionAt,
  initialStatus,
  initialLevel,
  defaultOrg,
  searchQuery,
  onNavigate,
  onAuthExpired,
}: ProfilesViewProps) {
  const [listData, setListData] = useState<ProfilesListResponse | null>(null);
  const [detail, setDetail] = useState<ProfileShowResponse | null>(null);
  const [preview, setPreview] = useState<ProfilePreviewResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [statusFilter, setStatusFilter] = useState(initialStatus);
  const [levelFilter, setLevelFilter] = useState(initialLevel);
  const [activeTab, setActiveTab] = useState(initialTab || "overview");
  const [overridesOnly, setOverridesOnly] = useState(false);
  const [showCreate, setShowCreate] = useState(false);

  // Editor state
  const [formUri, setFormUri] = useState(`profile://${defaultOrg}/risk/dev/new-profile`);
  const [formRawYaml, setFormRawYaml] = useState(
    `api_version: mahacata.profile/v0.1\nkind: ApplicationProfile\nmetadata:\n  name: new-profile\n  lifecycle_status: draft\ninheritance:\n  parent: null\n  override_policy: additive\nauthority:\n  default_level: L1_DRAFT\n`,
  );
  const [formMessage, setFormMessage] = useState("update profile");
  const [saving, setSaving] = useState(false);
  const [previewing, setPreviewing] = useState(false);
  const listSeqRef = useRef(0);
  const detailSeqRef = useRef(0);

  useEffect(() => {
    setActiveTab(initialTab || "overview");
  }, [initialTab]);

  useEffect(() => {
    setStatusFilter(initialStatus);
    setLevelFilter(initialLevel);
  }, [initialStatus, initialLevel]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load profiles.");
    },
    [onAuthExpired],
  );

  const loadList = useCallback(async () => {
    const seq = ++listSeqRef.current;
    setLoading(true);
    setError(null);
    try {
      const res = await fetchProfiles({
        status: statusFilter || undefined,
        level: levelFilter || undefined,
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
  }, [statusFilter, levelFilter, searchQuery, handleApiError]);

  const loadDetail = useCallback(async () => {
    if (!profileUri) return;
    const seq = ++detailSeqRef.current;
    setLoading(true);
    setError(null);
    setDetail(null);
    setPreview(null);
    try {
      const target = versionAt ? `${profileUri}?at=${versionAt}` : profileUri;
      const res = await showProfile(target);
      if (detailSeqRef.current !== seq) return;
      setDetail(res);
      setFormUri(res.uri);
      setFormRawYaml(res.raw_yaml);
    } catch (err) {
      if (detailSeqRef.current !== seq) return;
      setDetail(null);
      handleApiError(err);
    } finally {
      if (detailSeqRef.current === seq) {
        setLoading(false);
      }
    }
  }, [profileUri, versionAt, handleApiError]);

  const resetCreateForm = useCallback(() => {
    setFormUri(`profile://${defaultOrg}/risk/dev/new-profile`);
    setFormRawYaml(
      `api_version: mahacata.profile/v0.1\nkind: ApplicationProfile\nmetadata:\n  name: new-profile\n  lifecycle_status: draft\ninheritance:\n  parent: null\n  override_policy: additive\nauthority:\n  default_level: L1_DRAFT\n`,
    );
    setFormMessage("update profile");
    setPreview(null);
  }, [defaultOrg]);

  useEffect(() => {
    if (profileUri) {
      setShowCreate(false);
      void loadDetail();
    } else {
      setDetail(null);
      resetCreateForm();
      void loadList();
    }
  }, [profileUri, loadDetail, loadList, resetCreateForm]);

  const copyUri = (text: string) => {
    if (navigator.clipboard) {
      void navigator.clipboard.writeText(text);
      setNotice(`Copied ${text}`);
    }
  };

  const handlePreview = async (targetUri: string) => {
    setPreviewing(true);
    setError(null);
    try {
      const res = await previewProfile({ uri: targetUri, yaml: formRawYaml });
      setPreview(res);
    } catch (err) {
      handleApiError(err);
    } finally {
      setPreviewing(false);
    }
  };

  const handleSave = async (e: FormEvent, isCreate: boolean) => {
    e.preventDefault();
    setSaving(true);
    setError(null);
    setNotice(null);
    try {
      const targetUri = isCreate ? formUri.trim() : (profileUri ?? formUri.trim());
      const res = await saveProfile({
        uri: targetUri,
        yaml: formRawYaml,
        message: formMessage.trim() || "update profile",
      });
      setNotice(`Committed ${res.uri} (${res.pinned})`);
      if (isCreate) {
        setShowCreate(false);
        onNavigate(profileUriToPath(res.uri));
      } else {
        await loadDetail();
      }
    } catch (err) {
      handleApiError(err);
    } finally {
      setSaving(false);
    }
  };

  // DETAIL VIEW (/profiles/{org}/{domain}/{env}/{name})
  if (profileUri) {
    const res = detail?.resolution;
    const resolvedDoc = (res?.resolved ?? {}) as Record<string, unknown>;
    const meta = (resolvedDoc.metadata ?? {}) as Record<string, unknown>;
    const parentDoc = detail && detail.chain.length >= 2 ? detail.chain[detail.chain.length - 2].doc : undefined;
    const warningCount = res?.warnings.length ?? 0;

    const originEntries = Object.entries(res?.field_origins ?? {}).filter(([path, origin]) => {
      if (!overridesOnly) return true;
      const hasWarning = (res?.warnings ?? []).some((w) => w.includes(path));
      return origin !== "inherited" || hasWarning;
    });

    return (
      <div className="space-y-6">
        <div className="flex flex-wrap items-start justify-between gap-4">
          <div>
            <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Governance Profile</p>
            <div className="mt-1 flex flex-wrap items-center gap-2">
              <h1 className="text-2xl font-semibold text-white">
                {String(meta.display_name || meta.name || shortName(profileUri))}
              </h1>
              {typeof meta.lifecycle_status === "string" && (
                <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-xs text-slate-200">
                  {meta.lifecycle_status}
                </span>
              )}
              {warningCount > 0 && (
                <span className="rounded bg-amber-950/80 px-2 py-0.5 text-xs font-medium text-amber-300">
                  {warningCount} warning{warningCount === 1 ? "" : "s"}
                </span>
              )}
            </div>
            <p className="mt-1 font-mono text-xs text-slate-400">{profileUri}</p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {(detail?.commits.length ?? 0) > 0 && (
              <select
                aria-label="Profile version"
                value={versionAt}
                onChange={(e) => onNavigate(profileUriToPath(profileUri, { tab: activeTab, at: e.target.value }))}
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
              onClick={() => copyUri(detail?.latest_pin || profileUri)}
              className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 hover:border-slate-500"
            >
              Copy URI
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

        <div role="tablist" className="flex flex-wrap gap-2 border-b border-slate-800 pb-3 text-xs">
          {(["overview", "inheritance", "yaml", "bindings", "permissions"] as const).map((tab) => (
            <button
              key={tab}
              role="tab"
              aria-selected={activeTab === tab}
              type="button"
              onClick={() => {
                setActiveTab(tab);
                onNavigate(profileUriToPath(profileUri, { tab, at: versionAt }));
              }}
              className={`rounded-lg px-3.5 py-1.5 font-medium capitalize transition ${
                activeTab === tab
                  ? "bg-indigo-600 text-white"
                  : "border border-slate-700 bg-slate-900 text-slate-300 hover:border-slate-500"
              }`}
            >
              {tab === "yaml" ? "Edit YAML" : tab}
              {tab === "inheritance" && warningCount > 0 ? ` (${warningCount})` : ""}
            </button>
          ))}
        </div>

        {loading && !detail && <p className="text-sm text-slate-400">Loading profile...</p>}

        {detail && activeTab === "overview" && (
          <div className="grid gap-4 md:grid-cols-2 text-xs">
            {(
              [
                ["Identity & Metadata", "metadata"],
                ["Surfaces", "surfaces"],
                ["Authority", "authority"],
                ["Access & Hooks", "access"],
                ["Data Classification", "data"],
                ["Sandbox", "sandbox"],
                ["Evidence & Telemetry", "evidence"],
              ] as const
            ).map(([label, key]) => (
              <section key={key} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                <h2 className="text-sm font-semibold text-white">{label}</h2>
                <pre className="mt-2 overflow-x-auto rounded border border-slate-800 bg-slate-950 p-3 font-mono text-[11px] text-slate-300">
                  {JSON.stringify(resolvedDoc[key] ?? {}, null, 2)}
                </pre>
              </section>
            ))}
          </div>
        )}

        {detail && activeTab === "inheritance" && (
          <div className="space-y-4 text-xs">
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-4">
              <p className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">Ancestor Chain</p>
              <div className="mt-2 flex flex-wrap items-center gap-2">
                {detail.chain.map((node, idx) => (
                  <div key={node.uri} className="flex items-center gap-2">
                    {idx > 0 && <span className="text-slate-500">&rarr;</span>}
                    <button
                      type="button"
                      onClick={() => onNavigate(profileUriToPath(node.uri))}
                      className={`rounded-lg border px-2.5 py-1 font-mono ${
                        idx === detail.chain.length - 1
                          ? "border-indigo-500 bg-indigo-950/60 text-indigo-200"
                          : "border-slate-700 bg-slate-950 text-slate-300 hover:border-indigo-500"
                      }`}
                    >
                      {shortName(node.uri)}
                    </button>
                  </div>
                ))}
              </div>
            </section>

            {warningCount > 0 && (
              <div className="rounded-xl border border-amber-700 bg-amber-950/50 p-4 text-amber-200 space-y-1">
                <p className="font-semibold">Control-Loosening Warnings ({warningCount})</p>
                {res?.warnings.map((w, i) => (
                  <p key={i} className="font-mono text-[11px]">
                    &bull; {w}
                  </p>
                ))}
              </div>
            )}

            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-sm font-semibold text-white">
                  Field-by-Field Origins
                  <HelpTip
                    title="Profile Inheritance & Narrowing"
                    body="Shows whether each governance field was inherited from a parent base profile, overridden, narrowed (stricter), or loosened (requires review)."
                    docPath="nouns-and-uris.html"
                  />
                </h2>
                <label className="flex items-center gap-2 text-slate-300">
                  <input
                    type="checkbox"
                    checked={overridesOnly}
                    onChange={(e) => setOverridesOnly(e.target.checked)}
                    className="rounded border-slate-600"
                  />
                  Show overrides and warnings only
                </label>
              </div>
              <div className="mt-3 overflow-x-auto">
                <table className="w-full text-left text-xs">
                  <thead>
                    <tr className="border-b border-slate-800 text-[11px] uppercase text-slate-400">
                      <th className="px-2 py-2">Field Path</th>
                      <th className="px-2 py-2">Parent</th>
                      <th className="px-2 py-2">Child</th>
                      <th className="px-2 py-2">Resolved</th>
                      <th className="px-2 py-2">Origin</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-800/70">
                    {originEntries.map(([path, origin]) => (
                      <tr key={path}>
                        <td className="px-2 py-2 font-mono text-slate-200">{path}</td>
                        <td className="px-2 py-2 font-mono text-slate-400">
                          {JSON.stringify(getNestedValue(parentDoc, path)) ?? "—"}
                        </td>
                        <td className="px-2 py-2 font-mono text-slate-300">
                          {JSON.stringify(getNestedValue(detail.raw_doc, path)) ?? "—"}
                        </td>
                        <td className="px-2 py-2 font-mono text-indigo-300">
                          {JSON.stringify(getNestedValue(resolvedDoc, path)) ?? "—"}
                        </td>
                        <td className="px-2 py-2">
                          <span className={`rounded border px-2 py-0.5 font-mono text-[10px] ${originPillClass(origin)}`}>
                            {origin}
                          </span>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          </div>
        )}

        {detail && activeTab === "yaml" && (
          <form onSubmit={(e) => void handleSave(e, false)} className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h2 className="text-sm font-semibold text-white">Edit profile.yaml</h2>
              <button
                type="button"
                disabled={previewing}
                onClick={() => void handlePreview(profileUri)}
                className="rounded-lg border border-indigo-600 bg-indigo-950/60 px-3 py-1.5 font-medium text-indigo-200 hover:bg-indigo-900 disabled:opacity-50"
              >
                {previewing ? "Previewing..." : "Preview Resolution"}
              </button>
            </div>
            <textarea
              rows={18}
              value={formRawYaml}
              onChange={(e) => setFormRawYaml(e.target.value)}
              className="w-full rounded border border-slate-700 bg-slate-950 p-3 font-mono text-slate-100"
            />
            {preview && (
              <div
                className={`rounded-lg border p-3 space-y-1.5 ${
                  preview.valid
                    ? "border-emerald-800 bg-emerald-950/40 text-emerald-200"
                    : "border-rose-800 bg-rose-950/40 text-rose-200"
                }`}
              >
                <p className="font-semibold">
                  {preview.valid
                    ? `Preview valid (${preview.warnings.length} warning(s))`
                    : `Preview failed: ${preview.error}`}
                </p>
                {preview.warnings.map((w, i) => (
                  <p key={i} className="font-mono text-[11px] text-amber-200">
                    Warning: {w}
                  </p>
                ))}
              </div>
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
                {saving ? "Committing..." : "Commit Profile"}
              </button>
            </div>
          </form>
        )}

        {detail && activeTab === "bindings" && (
          <div className="space-y-4 text-xs">
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">
                Bound User-Facing Apps ({detail.bound_apps.length})
                <HelpTip
                  title="Apps Bound to This Profile"
                  body="Config-backed app:// instances pinned to this governance profile, with drift detection when a newer profile commit exists."
                  uri="app://org/domain/env/project/app_name"
                  docPath="nouns-and-uris.html"
                />
              </h2>
              {detail.bound_apps.length === 0 ? (
                <p className="mt-3 text-slate-500">No apps currently bind this profile.</p>
              ) : (
                <div className="mt-3 space-y-2">
                  {detail.bound_apps.map((app) => (
                    <div
                      key={app.app_uri}
                      className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3.5 py-2.5"
                    >
                      <div>
                        <button
                          type="button"
                          onClick={() => onNavigate(userAppUriToPath(app.app_uri))}
                          className="font-semibold text-indigo-300 hover:underline"
                        >
                          {app.name}
                        </button>
                        <p className="font-mono text-[11px] text-slate-400">{app.app_uri}</p>
                      </div>
                      <div className="flex items-center gap-2">
                        <span className="rounded bg-slate-800 px-2 py-0.5 text-[11px] text-slate-300">{app.status}</span>
                        {app.pin_drift && (
                          <span className="rounded bg-amber-950/80 px-2 py-0.5 text-[11px] text-amber-300">
                            Pin Drift
                          </span>
                        )}
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </section>
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <h2 className="text-sm font-semibold text-white">Recorded Runs ({detail.runs.length})</h2>
              {detail.runs.length === 0 ? (
                <p className="mt-3 text-slate-500">No runs recorded under this profile pin yet.</p>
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
                      <span className="font-mono text-[11px] text-slate-400">{r.profile_pin || r.status}</span>
                    </div>
                  ))}
                </div>
              )}
            </section>
          </div>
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

  // INDEX VIEW (/profiles)
  const profiles = listData?.profiles ?? [];
  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Registries</p>
          <h1 className="mt-1 text-2xl font-semibold text-white">
            Profiles ({profiles.length})
            <HelpTip
              title="Governance Profiles"
              body="Inheritable profile.yaml contracts defining allowed surfaces, authority levels, access broker hooks, data classification, sandbox rules, and evidence requirements."
              uri="profile://org/domain/env/name"
              docPath="nouns-and-uris.html"
            />
          </h1>
          <p className="mt-1 text-xs text-slate-400">
            Inheritable <span className="font-mono text-indigo-300">profile://</span> governance and runtime contracts
            with multi-hop override auditing.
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
          {showCreate ? "Close Drawer" : "+ New Profile"}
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
          <h2 className="text-sm font-semibold text-white">New Profile Contract</h2>
          <input
            required
            value={formUri}
            onChange={(e) => setFormUri(e.target.value)}
            placeholder={`profile://${defaultOrg}/risk/dev/my-profile`}
            className="w-full rounded border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-white"
          />
          <textarea
            rows={12}
            value={formRawYaml}
            onChange={(e) => setFormRawYaml(e.target.value)}
            className="w-full rounded border border-slate-700 bg-slate-950 p-3 font-mono text-slate-100"
          />
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => void handlePreview(formUri.trim())}
              className="rounded-lg border border-indigo-600 px-3 py-1.5 text-indigo-200 hover:bg-indigo-950"
            >
              Preview
            </button>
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
              {saving ? "Saving..." : "Commit Profile"}
            </button>
          </div>
          {preview && (
            <div className="rounded border border-slate-700 bg-slate-950 p-2.5 text-[11px]">
              {preview.valid
                ? `Preview OK (${preview.warnings.length} warning(s))`
                : `Preview error: ${preview.error}`}
            </div>
          )}
        </form>
      )}

      <div className="flex flex-wrap items-center gap-2 text-xs">
        <select
          aria-label="Filter by lifecycle status"
          value={statusFilter}
          onChange={(e) => {
            const nextStatus = e.target.value;
            setStatusFilter(nextStatus);
            const params = new URLSearchParams();
            if (nextStatus) params.set("status", nextStatus);
            if (levelFilter) params.set("level", levelFilter);
            const qs = params.toString();
            onNavigate(qs ? `/profiles?${qs}` : "/profiles", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All statuses</option>
          {LIFECYCLE_STATUSES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        <select
          aria-label="Filter by authority level"
          value={levelFilter}
          onChange={(e) => {
            const nextLevel = e.target.value;
            setLevelFilter(nextLevel);
            const params = new URLSearchParams();
            if (statusFilter) params.set("status", statusFilter);
            if (nextLevel) params.set("level", nextLevel);
            const qs = params.toString();
            onNavigate(qs ? `/profiles?${qs}` : "/profiles", { replace: true });
          }}
          className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-slate-200"
        >
          <option value="">All authority tiers</option>
          {AUTHORITY_LEVELS.map((lvl) => (
            <option key={lvl} value={lvl}>
              {lvl}
            </option>
          ))}
        </select>
      </div>

      {loading && !listData ? (
        <p className="text-sm text-slate-400">Loading profiles...</p>
      ) : profiles.length === 0 ? (
        <p className="rounded-xl border border-slate-800 bg-slate-900 p-6 text-sm text-slate-400">
          No governance profiles match the active filter.
        </p>
      ) : (
        <div className="overflow-x-auto rounded-xl border border-slate-800 bg-slate-900">
          <table className="min-w-full divide-y divide-slate-800 text-left text-xs">
            <thead className="bg-slate-900/90 uppercase text-slate-400">
              <tr>
                <th className="px-3 py-2.5">Profile</th>
                <th className="px-3 py-2.5">Lifecycle</th>
                <th className="px-3 py-2.5">Authority</th>
                <th className="px-3 py-2.5">Parent / Policy</th>
                <th className="px-3 py-2.5">Bound Apps</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {profiles.map((p) => (
                <tr key={p.uri} className="hover:bg-slate-800/40">
                  <td className="px-3 py-2.5">
                    <button
                      type="button"
                      onClick={() => onNavigate(profileUriToPath(p.uri))}
                      className="text-left font-semibold text-indigo-300 hover:underline"
                    >
                      {p.display_name}
                    </button>
                    <p className="font-mono text-[11px] text-slate-400">{p.uri}</p>
                  </td>
                  <td className="px-3 py-2.5">
                    <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-slate-200">
                      {p.lifecycle_status ?? "—"}
                    </span>
                  </td>
                  <td className="px-3 py-2.5 font-mono text-indigo-300">{p.default_level ?? "inherited"}</td>
                  <td className="px-3 py-2.5">
                    {p.parent ? (
                      <button
                        type="button"
                        onClick={() => onNavigate(profileUriToPath(p.parent!))}
                        className="font-mono text-[11px] text-slate-300 hover:text-indigo-300 hover:underline"
                      >
                        {shortName(p.parent)}
                      </button>
                    ) : (
                      <span className="text-slate-500">root</span>
                    )}
                    {p.override_policy && (
                      <span className="ml-2 rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] text-slate-300">
                        {p.override_policy}
                      </span>
                    )}
                  </td>
                  <td className="px-3 py-2.5 font-mono text-slate-300">{p.bound_apps_count}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
