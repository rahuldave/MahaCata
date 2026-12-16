import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ApiError, catCatalogUri, fetchCatalogItems, fetchScopedAsset, listCatalogUri, saveScopedAsset } from "../api";
import type { CatalogCatResponse } from "../types";
import { canonicalSegments, dataUriToPath, encodeSubpath, encodeUriSegment } from "../urlState";

export type ScopedAssetKind = "prompts" | "skills" | "answers";

interface AssetRow {
  uri: string;
  name: string;
  scheme: string;
  kind: "file" | "folder";
  size: number | null;
}

interface ScopedAssetsPanelProps {
  assetKind: ScopedAssetKind;
  scopeKind: "project" | "app" | "experiment";
  scopeUri: string;
  subpath: string;
  searchQuery: string;
  onSelectSubpath: (nextSubpath: string) => void;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
}

const PROMPT_SUBPATHS = ["", "system", "user"] as const;

function stripScheme(uri: string): string {
  const clean = uri.split("?", 1)[0].trim();
  const sep = clean.indexOf("://");
  return (sep >= 0 ? clean.slice(sep + 3) : clean).replace(/^\/+|\/+$/g, "");
}

function decodedSegmentsOf(uri: string): string[] {
  return canonicalSegments(stripScheme(uri)).map((s) => s.toLowerCase());
}

function titleCase(kind: ScopedAssetKind): string {
  return kind.charAt(0).toUpperCase() + kind.slice(1);
}

export function ScopedAssetsPanel({
  assetKind,
  scopeKind,
  scopeUri,
  subpath,
  searchQuery,
  onSelectSubpath,
  onNavigate,
  onAuthExpired,
}: ScopedAssetsPanelProps) {
  const [items, setItems] = useState<AssetRow[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [previewUri, setPreviewUri] = useState<string | null>(null);
  const [previewData, setPreviewData] = useState<CatalogCatResponse | null>(null);
  const [loadingPreview, setLoadingPreview] = useState(false);

  // Commit-on-save editor state
  const [editorOpen, setEditorOpen] = useState(false);
  const [editorUri, setEditorUri] = useState("");
  const [editorContent, setEditorContent] = useState("");
  const [editorMessage, setEditorMessage] = useState("");
  const [editorPreviewMode, setEditorPreviewMode] = useState(false);
  const [savingAsset, setSavingAsset] = useState(false);
  const [saveNotice, setSaveNotice] = useState<string | null>(null);

  const loadSeqRef = useRef(0);
  const previewSeqRef = useRef(0);
  const mountedRef = useRef(true);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      loadSeqRef.current += 1;
      previewSeqRef.current += 1;
    };
  }, []);

  const scheme = assetKind.slice(0, -1); // prompt | skill | answer
  const scopeCore = stripScheme(scopeUri);
  const canonicalPrefix = scopeCore ? `${scheme}://${scopeCore}` : `${scheme}://`;
  const encodedSubpath = encodeSubpath(subpath);
  const scopedTargetUri = scopeCore ? `${canonicalPrefix}${encodedSubpath}` : "";
  const scopeEnvPrefix = useMemo(() => {
    const parts = scopeCore.split("/").filter(Boolean);
    return parts.length >= 3 ? `${scheme}://${parts.slice(0, 3).join("/")}` : "";
  }, [scheme, scopeCore]);

  const handleApiError = useCallback(
    (err: unknown) => {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Failed to load scoped assets.");
    },
    [onAuthExpired],
  );

  const loadAssets = useCallback(async () => {
    const seq = ++loadSeqRef.current;
    setLoading(true);
    setError(null);
    setItems([]);

    // Query both the scoped catalog prefix (catches arbitrarily nested assets even when
    // catalog discovery scans only 1 level) and the global catalog index in parallel.
    const [scopedRes, globalRes] = await Promise.allSettled([
      scopedTargetUri ? listCatalogUri(scopedTargetUri) : Promise.resolve(null),
      fetchCatalogItems(),
    ]);
    if (!mountedRef.current || loadSeqRef.current !== seq) return;

    const merged = new Map<string, AssetRow>();
    let firstHardError: unknown = null;

    if (scopedRes.status === "fulfilled" && scopedRes.value) {
      const baseTarget = scopedTargetUri.replace(/\/+$/, "");
      for (const entry of scopedRes.value.entries ?? []) {
        const cleanName = (entry.name || "").replace(/^\/+|\/+$/g, "");
        if (!cleanName || cleanName === ".provcat") continue;
        // catalog/ls returns physical store URIs from the driver; synthesize the canonical
        // logical URI under scopedTargetUri so least-privilege broker checks & prefix matching work.
        const logicalUri = entry.uri.startsWith(`${scheme}://`)
          ? entry.uri
          : `${baseTarget}/${encodeUriSegment(cleanName)}`;
        merged.set(logicalUri, {
          uri: logicalUri,
          name: cleanName,
          scheme,
          kind: entry.kind,
          size: entry.size,
        });
      }
    } else if (scopedRes.status === "rejected") {
      const err = scopedRes.reason;
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      // 404 (not created yet) means empty; 400 (scheme not configured) shows a clear inline notice.
      if (err instanceof ApiError && err.status === 400) {
        firstHardError = new Error(
          `Scheme ${scheme}:// is not configured in provcat.yaml yet (${err.message}). Configure it under Systems -> Schemes to store ${assetKind}.`,
        );
      } else if (!(err instanceof ApiError && err.status === 404)) {
        firstHardError = err;
      }
    }

    if (globalRes.status === "fulfilled") {
      for (const item of globalRes.value.items ?? []) {
        if (!merged.has(item.uri)) {
          merged.set(item.uri, {
            uri: item.uri,
            name: item.name,
            scheme: item.scheme,
            kind: item.kind,
            size: item.size,
          });
        }
      }
    } else {
      const err = globalRes.reason;
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      // For least-privilege users with scoped access only (global catalog.read("*") -> 403),
      // suppress the global 403 when scoped prefix listing succeeded or cleanly returned empty.
      const suppressGlobal403 = err instanceof ApiError && err.status === 403 && Boolean(scopedTargetUri) && !firstHardError;
      if (!suppressGlobal403 && !firstHardError) {
        firstHardError = err;
      }
    }

    setItems(Array.from(merged.values()));
    if (firstHardError) {
      handleApiError(firstHardError);
    }
    if (mountedRef.current && loadSeqRef.current === seq) {
      setLoading(false);
    }
  }, [handleApiError, onAuthExpired, scheme, scopedTargetUri]);

  useEffect(() => {
    void loadAssets();
  }, [loadAssets]);

  useEffect(() => {
    previewSeqRef.current += 1;
    setPreviewUri(null);
    setPreviewData(null);
    setLoadingPreview(false);
  }, [assetKind, scopeUri, subpath]);

  async function handlePreview(uri: string) {
    const seq = ++previewSeqRef.current;
    setPreviewUri(uri);
    setPreviewData(null);
    setLoadingPreview(true);
    setError(null);
    try {
      const res = await catCatalogUri(uri);
      if (!mountedRef.current || previewSeqRef.current !== seq) return;
      setPreviewData(res);
    } catch (err) {
      if (!mountedRef.current || previewSeqRef.current !== seq) return;
      handleApiError(err);
    } finally {
      if (mountedRef.current && previewSeqRef.current === seq) {
        setLoadingPreview(false);
      }
    }
  }

  async function handleOpenEditor(uri?: string) {
    setError(null);
    setSaveNotice(null);
    setEditorPreviewMode(false);
    if (!uri) {
      const defaultFile = assetKind === "prompts" ? "system.md" : assetKind === "skills" ? "SKILL.md" : "reference.txt";
      const base = (scopedTargetUri || canonicalPrefix).replace(/\/+$/, "");
      setEditorUri(`${base}/${defaultFile}`);
      setEditorContent("");
      setEditorMessage(`add ${assetKind.slice(0, -1)}`);
      setEditorOpen(true);
      return;
    }
    try {
      const res = await fetchScopedAsset(uri);
      setEditorUri(res.uri);
      setEditorContent(res.content);
      setEditorMessage(`update ${uri.split("/").pop() ?? "asset"}`);
      setEditorOpen(true);
    } catch (err) {
      handleApiError(err);
    }
  }

  async function handleCommitSave(e: React.FormEvent) {
    e.preventDefault();
    if (!editorUri.trim()) return;
    setSavingAsset(true);
    setError(null);
    setSaveNotice(null);
    try {
      const saved = await saveScopedAsset({
        uri: editorUri.trim(),
        content: editorContent,
        message: editorMessage.trim() || `update ${assetKind.slice(0, -1)}`,
      });
      setSaveNotice(`Committed ${saved.uri} -> ${saved.pinned} (${saved.size} bytes).`);
      setEditorOpen(false);
      void loadAssets();
    } catch (err) {
      handleApiError(err);
    } finally {
      setSavingAsset(false);
    }
  }

  const { scopedItems, sharedItems } = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    const prefixSegs = scopeCore ? decodedSegmentsOf(canonicalPrefix) : [];
    // subpath is already single-decoded by parseRoute(); split directly without double-decoding.
    const subSegs = subpath
      .split("/")
      .map((s) => s.trim())
      .filter(Boolean)
      .map((s) => s.toLowerCase());

    const schemeItems = items.filter((item) => {
      if (item.scheme !== scheme) return false;
      if (q && !item.uri.toLowerCase().includes(q) && !item.name.toLowerCase().includes(q)) return false;
      return true;
    });

    const hasSubSegMatch = (segs: string[]): boolean => {
      if (subSegs.length === 0) return true;
      for (let i = 0; i <= segs.length - subSegs.length; i += 1) {
        let match = true;
        for (let j = 0; j < subSegs.length; j += 1) {
          if (segs[i + j] !== subSegs[j]) {
            match = false;
            break;
          }
        }
        if (match) return true;
      }
      return false;
    };

    const direct: AssetRow[] = [];
    const shared: AssetRow[] = [];
    for (const item of schemeItems) {
      const itemSegs = decodedSegmentsOf(item.uri);
      const matchesDirect =
        prefixSegs.length > 0 &&
        itemSegs.length >= prefixSegs.length &&
        prefixSegs.every((seg, idx) => itemSegs[idx] === seg);
      if (matchesDirect) {
        const relSegs = itemSegs.slice(prefixSegs.length);
        if (hasSubSegMatch(relSegs)) {
          direct.push(item);
        }
      } else if (hasSubSegMatch(itemSegs)) {
        shared.push(item);
      }
    }
    return { scopedItems: direct, sharedItems: shared };
  }, [items, scheme, scopeCore, canonicalPrefix, subpath, searchQuery]);

  const renderAssetTable = (rows: AssetRow[], emptyMsg: string) => {
    if (rows.length === 0) {
      return <p className="mt-3 text-xs text-slate-500">{emptyMsg}</p>;
    }
    return (
      <div className="mt-3 overflow-x-auto">
        <table className="w-full text-left text-xs">
          <thead>
            <tr className="border-b border-slate-800 text-slate-400">
              <th className="py-2 pr-3 font-medium">Name</th>
              <th className="px-2 py-2 font-medium">Catalog URI</th>
              <th className="px-2 py-2 font-medium">Kind</th>
              <th className="px-2 py-2 font-medium">Size</th>
              <th className="px-2 py-2 font-medium">Actions</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/70">
            {rows.map((item) => (
              <tr key={item.uri}>
                <td className="py-2 pr-3 font-mono text-white">
                  {item.name}
                  {item.kind === "folder" ? "/" : ""}
                </td>
                <td className="break-all px-2 py-2 font-mono text-[11px] text-slate-300">{item.uri}</td>
                <td className="px-2 py-2 text-slate-400">{item.kind}</td>
                <td className="px-2 py-2 font-mono text-slate-400">
                  {item.size !== null ? `${item.size} B` : "—"}
                </td>
                <td className="px-2 py-2">
                  <div className="flex flex-wrap gap-1.5">
                    {(() => {
                      if (item.kind !== "folder" || !scopeCore) return null;
                      const scopeSegs = canonicalSegments(scopeCore);
                      const itemSegs = canonicalSegments(stripScheme(item.uri));
                      if (
                        itemSegs.length <= scopeSegs.length ||
                        !scopeSegs.every((seg, idx) => itemSegs[idx].toLowerCase() === seg.toLowerCase())
                      ) {
                        return null;
                      }
                      const relSubpath = itemSegs.slice(scopeSegs.length).join("/");
                      return (
                        <button
                          type="button"
                          onClick={() => onSelectSubpath(relSubpath)}
                          className="rounded border border-indigo-700 px-2 py-0.5 text-[11px] text-indigo-300 hover:bg-indigo-950"
                        >
                          Open folder
                        </button>
                      );
                    })()}
                    {item.kind === "file" && (
                      <>
                        <button
                          type="button"
                          onClick={() => void handlePreview(item.uri)}
                          className="rounded border border-indigo-700 px-2 py-0.5 text-[11px] text-indigo-300 hover:bg-indigo-950"
                        >
                          Preview
                        </button>
                        <button
                          type="button"
                          onClick={() => void handleOpenEditor(item.uri)}
                          className="rounded border border-emerald-700 px-2 py-0.5 text-[11px] text-emerald-300 hover:bg-emerald-950"
                        >
                          Edit
                        </button>
                      </>
                    )}
                    <button
                      type="button"
                      onClick={() => onNavigate(dataUriToPath(item.uri))}
                      className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-200 hover:border-indigo-500"
                    >
                      Open in Data
                    </button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    );
  };

  return (
    <div className="space-y-4">
      <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-sm font-semibold text-white">
              {scopeKind === "experiment" ? "Experiment-Scoped" : "Project-Scoped"} {titleCase(assetKind)}
            </h2>
            <p className="mt-1 font-mono text-xs text-slate-400">
              Canonical prefix: <span className="text-indigo-300">{scopedTargetUri || canonicalPrefix}</span>
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            {assetKind === "prompts" && (
              <div className="flex items-center gap-1 text-xs">
                {PROMPT_SUBPATHS.map((sp) => (
                  <button
                    key={sp || "all"}
                    type="button"
                    onClick={() => onSelectSubpath(sp)}
                    className={`rounded-lg px-2.5 py-1 font-medium transition ${
                      subpath.toLowerCase() === sp
                        ? "bg-indigo-600 text-white"
                        : "border border-slate-700 bg-slate-950 text-slate-300 hover:border-slate-500"
                    }`}
                  >
                    {sp || "all prompts"}
                  </button>
                ))}
              </div>
            )}
            {subpath && (
              <div className="flex items-center gap-1 text-xs">
                <button
                  type="button"
                  onClick={() => {
                    const segs = subpath.split("/").filter(Boolean);
                    segs.pop();
                    onSelectSubpath(segs.join("/"));
                  }}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-300 hover:border-slate-500"
                >
                  &uarr; Up
                </button>
                <button
                  type="button"
                  onClick={() => onSelectSubpath("")}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-slate-300 hover:border-slate-500"
                >
                  Root
                </button>
              </div>
            )}
            {scopeCore && (
              <button
                type="button"
                onClick={() => void handleOpenEditor()}
                className="rounded-lg bg-indigo-600 px-2.5 py-1 text-xs font-medium text-white hover:bg-indigo-500"
              >
                + New {titleCase(assetKind).slice(0, -1)}
              </button>
            )}
            <button
              type="button"
              onClick={() => void loadAssets()}
              className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs text-slate-300 hover:border-slate-500"
            >
              Refresh
            </button>
          </div>
        </div>

        {saveNotice && (
          <div className="mt-3 rounded-lg border border-emerald-800 bg-emerald-950/60 px-3 py-2 text-xs text-emerald-200">
            {saveNotice}
          </div>
        )}

        {editorOpen && (
          <form
            onSubmit={(e) => void handleCommitSave(e)}
            className="mt-4 space-y-3 rounded-lg border border-indigo-800/70 bg-slate-950 p-4 text-xs"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="font-semibold text-white">Commit-on-Save Editor</span>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => setEditorPreviewMode((v) => !v)}
                  className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:text-white"
                >
                  {editorPreviewMode ? "Edit Source" : "Preview"}
                </button>
                <button
                  type="button"
                  onClick={() => setEditorOpen(false)}
                  className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-400 hover:text-white"
                >
                  Cancel
                </button>
              </div>
            </div>
            <input
              required
              value={editorUri}
              onChange={(e) => setEditorUri(e.target.value)}
              placeholder={`${scheme}://org/domain/env/.../file.md`}
              className="w-full rounded border border-slate-700 bg-slate-900 px-3 py-1.5 font-mono text-white"
            />
            {editorPreviewMode ? (
              <pre className="max-h-72 overflow-auto whitespace-pre-wrap rounded border border-slate-800 bg-slate-900 p-3 font-sans text-xs text-slate-200">
                {editorContent || "(empty)"}
              </pre>
            ) : (
              <textarea
                rows={10}
                value={editorContent}
                onChange={(e) => setEditorContent(e.target.value)}
                placeholder="Write prompt, skill, or reference answer text..."
                className="w-full rounded border border-slate-700 bg-slate-900 p-3 font-mono text-xs text-slate-100"
              />
            )}
            <div className="flex flex-wrap items-center gap-2">
              <input
                value={editorMessage}
                onChange={(e) => setEditorMessage(e.target.value)}
                placeholder="Commit message"
                className="min-w-52 flex-1 rounded border border-slate-700 bg-slate-900 px-3 py-1.5 text-white"
              />
              <button
                type="submit"
                disabled={savingAsset}
                className="rounded-lg bg-emerald-600 px-4 py-1.5 font-medium text-white hover:bg-emerald-500 disabled:opacity-50"
              >
                {savingAsset ? "Committing..." : "Commit Save"}
              </button>
            </div>
          </form>
        )}

        {error && (
          <div role="alert" className="mt-3 rounded-lg border border-rose-800 bg-rose-950/60 px-3 py-2 text-xs text-rose-200">
            {error}
          </div>
        )}

        {loading && items.length === 0 ? (
          <p className="mt-3 text-xs text-slate-400">Loading {assetKind}...</p>
        ) : (
          renderAssetTable(
            scopedItems,
            scopeCore
              ? `No ${assetKind} found under ${scopedTargetUri || canonicalPrefix} yet. Commit files under this prefix to attach versioned ${assetKind} directly to this ${scopeKind}.`
              : `Select an experiment to view experiment-scoped ${assetKind}.`,
          )
        )}
      </section>

      {previewUri && (
        <section className="rounded-xl border border-indigo-900/70 bg-slate-900 p-5 text-xs">
          <div className="flex items-center justify-between gap-2">
            <p className="break-all font-mono text-indigo-300">{previewUri}</p>
            <button
              type="button"
              onClick={() => {
                previewSeqRef.current += 1;
                setPreviewUri(null);
                setPreviewData(null);
                setLoadingPreview(false);
              }}
              className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:text-white"
            >
              Close
            </button>
          </div>
          {loadingPreview ? (
            <p className="mt-2 text-slate-400">Loading preview...</p>
          ) : previewData ? (
            <pre className="mt-3 max-h-72 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-xs text-slate-200">
              {previewData.is_text ? previewData.text : `[binary base64]\n${previewData.content_b64 ?? ""}`}
            </pre>
          ) : null}
        </section>
      )}

      <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
        <h3 className="text-sm font-semibold text-white">
          Catalog {titleCase(assetKind)} ({sharedItems.length})
        </h3>
        <p className="mt-1 text-xs text-slate-400">
          {scopeEnvPrefix
            ? `Other ${scheme}:// entries across the catalog (including shared templates under ${scopeEnvPrefix}).`
            : `All discovered ${scheme}:// entries in the catalog.`}
        </p>
        {renderAssetTable(sharedItems, `No additional ${scheme}:// entries discovered in catalog.`)}
      </section>
    </div>
  );
}
