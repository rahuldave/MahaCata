import { useEffect, useMemo, useRef, useState, type FormEvent, type ReactNode } from "react";
import { ApiError, fetchEvidenceOutputPreview } from "../api";
import type { UiDocAst, UiDocAstNode, UiDocInlineToken, WaitConflictDetail } from "../types";
import {
  buildArtifactPreviewUrl,
  buildInitialFormValues,
  buildValidatedPayload,
  extractSchemaProperties,
  isComplexJsonField,
  isInstantApprovalGate,
  isSafeHttpUrl,
  parseArtifactRef,
  resolveContextTable,
  resolveRenderNodes,
  shouldShowSubmitButton,
  waitStatusBadgeClass,
} from "../uiDocModel";

export type UiDocSurface = "inline" | "full" | "app_start";

export interface UiDocRendererProps {
  /** Stable key (such as wait_id or app_uri) used to preserve user drafts across SSE refreshes (`keepDraft`). */
  draftKey: string;
  /** Visual density and layout seam: full inbox page, compact inline run card, or app start form. */
  surface?: UiDocSurface;
  ast?: UiDocAst | null;
  uiDocText?: string | null;
  schema?: Record<string, unknown> | null;
  context?: Record<string, unknown> | null;
  runId?: string | null;
  promptText?: string | null;
  waitKind?: string;
  bodiesRedacted?: boolean;
  disabled?: boolean;
  submitting?: boolean;
  settledReceipt?: WaitConflictDetail | null;
  submitLabel?: string;
  onSubmit: (
    payload: Record<string, unknown>,
    decision?: "approved" | "rejected" | "answered",
  ) => Promise<void> | void;
  onCancelWait?: () => Promise<void> | void;
  onAuthExpired?: () => void;
}

function renderInline(tokens: UiDocInlineToken[] | undefined, keyPrefix: string): ReactNode[] {
  if (!Array.isArray(tokens)) return [];
  return tokens.map((tok, idx) => {
    const key = `${keyPrefix}-${idx}`;
    switch (tok.type) {
      case "text":
        return <span key={key}>{tok.text}</span>;
      case "code":
        return (
          <code key={key} className="rounded bg-slate-800 px-1 py-0.5 font-mono text-[11px] text-indigo-200">
            {tok.code}
          </code>
        );
      case "strong":
        return (
          <strong key={key} className="font-semibold text-white">
            {renderInline(tok.children, key)}
          </strong>
        );
      case "em":
        return (
          <em key={key} className="italic text-slate-200">
            {renderInline(tok.children, key)}
          </em>
        );
      case "link":
        if (isSafeHttpUrl(tok.href)) {
          return (
            <a
              key={key}
              href={tok.href}
              target="_blank"
              rel="noopener noreferrer"
              className="text-indigo-300 underline hover:text-indigo-200"
            >
              {tok.text}
            </a>
          );
        }
        return <span key={key}>{tok.text}</span>;
      default:
        return null;
    }
  });
}

function calloutClasses(kind: string): string {
  switch (kind) {
    case "danger":
      return "border-rose-700/80 bg-rose-950/50 text-rose-200";
    case "warning":
      return "border-amber-700/80 bg-amber-950/50 text-amber-200";
    default:
      return "border-indigo-700/70 bg-indigo-950/40 text-indigo-200";
  }
}

export function UiDocRenderer({
  draftKey,
  surface = "full",
  ast,
  uiDocText,
  schema,
  context,
  runId,
  promptText,
  waitKind,
  bodiesRedacted = false,
  disabled = false,
  submitting = false,
  settledReceipt = null,
  submitLabel,
  onSubmit,
  onCancelWait,
  onAuthExpired,
}: UiDocRendererProps) {
  const draftsRef = useRef<Map<string, Record<string, unknown>>>(new Map());
  const rawJsonDraftsRef = useRef<Map<string, string>>(new Map());
  const prevDraftKeyRef = useRef<string>(draftKey);
  const latestContextRef = useRef<{ draftKey: string; runId: string | null | undefined }>({ draftKey, runId });
  latestContextRef.current = { draftKey, runId };
  const { properties, required } = useMemo(() => extractSchemaProperties(schema), [schema]);
  const nodes = useMemo(() => resolveRenderNodes(ast, schema), [ast, schema]);

  const [values, setValues] = useState<Record<string, unknown>>(() => {
    const existing = draftsRef.current.get(draftKey);
    const init = buildInitialFormValues(schema, existing);
    draftsRef.current.set(draftKey, init);
    return init;
  });
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [artifactPreviews, setArtifactPreviews] = useState<Record<string, { text: string; truncated: boolean }>>({});
  const [artifactErrors, setArtifactErrors] = useState<Record<string, string>>({});
  const [loadingArtifact, setLoadingArtifact] = useState<string | null>(null);
  const [rawJsonMode, setRawJsonMode] = useState(false);
  const [rawJsonText, setRawJsonText] = useState(() => rawJsonDraftsRef.current.get(draftKey) ?? "{}");
  const [rawJsonError, setRawJsonError] = useState<string | null>(null);

  // Sync form state when draftKey or schema changes, preserving any existing user draft for the same key (`keepDraft`).
  useEffect(() => {
    const keyChanged = prevDraftKeyRef.current !== draftKey;
    prevDraftKeyRef.current = draftKey;
    const existing = draftsRef.current.get(draftKey);
    const next = buildInitialFormValues(schema, existing);
    draftsRef.current.set(draftKey, next);
    setValues(next);
    setFieldErrors({});
    setRawJsonError(null);
    if (keyChanged) {
      setRawJsonMode(false);
      setRawJsonText(rawJsonDraftsRef.current.get(draftKey) ?? "{}");
      setArtifactPreviews({});
      setArtifactErrors({});
      setLoadingArtifact(null);
    } else if (bodiesRedacted) {
      setRawJsonMode(false);
    }
  }, [draftKey, schema, bodiesRedacted]);

  function updateField(name: string, val: unknown) {
    setValues((prev) => {
      const next = { ...prev, [name]: val };
      draftsRef.current.set(draftKey, next);
      return next;
    });
    setFieldErrors((prev) => {
      if (!(name in prev)) return prev;
      const copy = { ...prev };
      delete copy[name];
      return copy;
    });
  }

  const isLocked = disabled || submitting || settledReceipt !== null;
  const hasAnyControl = nodes.some((n) => n.type === "field" || n.type === "choice" || n.type === "confirm");
  const showSubmit = shouldShowSubmitButton({
    nodes,
    waitKind,
    surface,
    rawJsonMode,
    bodiesRedacted,
  });
  const compact = surface === "inline";

  async function handlePreviewArtifact(ref: string) {
    const parsed = parseArtifactRef(ref);
    if (!parsed || parsed.scheme !== "output" || !runId) return;
    const reqDraftKey = draftKey;
    const reqRunId = runId;
    setLoadingArtifact(ref);
    setArtifactErrors((prev) => {
      const copy = { ...prev };
      delete copy[ref];
      return copy;
    });
    try {
      const res = await fetchEvidenceOutputPreview(reqRunId, parsed.relPath);
      if (latestContextRef.current.draftKey !== reqDraftKey || latestContextRef.current.runId !== reqRunId) {
        return;
      }
      setArtifactPreviews((prev) => ({
        ...prev,
        [ref]: {
          text: res.is_text && res.text !== null ? res.text : "(binary or empty artifact)",
          truncated: res.truncated,
        },
      }));
    } catch (err) {
      if (latestContextRef.current.draftKey !== reqDraftKey || latestContextRef.current.runId !== reqRunId) {
        return;
      }
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired?.();
        return;
      }
      setArtifactErrors((prev) => ({
        ...prev,
        [ref]: err instanceof Error ? err.message : "Could not load artifact preview.",
      }));
    } finally {
      if (latestContextRef.current.draftKey === reqDraftKey && latestContextRef.current.runId === reqRunId) {
        setLoadingArtifact(null);
      }
    }
  }

  function submitValues(overrideValues?: Record<string, unknown>, explicitDecision?: "approved" | "rejected" | "answered") {
    if (isLocked || bodiesRedacted) return;
    const candidate = overrideValues ?? values;
    if (rawJsonMode || !hasAnyControl) {
      try {
        const parsed = JSON.parse(rawJsonText) as unknown;
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          setRawJsonError("Response must be a JSON object.");
          return;
        }
        setRawJsonError(null);
        void onSubmit(parsed as Record<string, unknown>, explicitDecision);
      } catch (err) {
        setRawJsonError(err instanceof Error ? err.message : "Invalid JSON.");
      }
      return;
    }

    const { payload, errors } = buildValidatedPayload(candidate, schema);
    if (Object.keys(errors).length > 0) {
      setFieldErrors(errors);
      return;
    }
    setFieldErrors({});
    void onSubmit(payload, explicitDecision);
  }

  function handleFormSubmit(e: FormEvent) {
    e.preventDefault();
    submitValues(undefined, waitKind === "approval" ? undefined : "answered");
  }

  function renderNode(node: UiDocAstNode, idx: number, prefix: string): ReactNode {
    const key = `${prefix}-${idx}`;
    switch (node.type) {
      case "heading": {
        const lvl = Math.max(1, Math.min(4, node.level || 2));
        const cls =
          lvl === 1
            ? "text-base font-semibold text-white"
            : lvl === 2
              ? "text-sm font-semibold text-white"
              : "text-xs font-semibold uppercase tracking-wide text-slate-200";
        return (
          <div key={key} role="heading" aria-level={lvl + 1} className={cls}>
            {renderInline(node.children, key)}
          </div>
        );
      }
      case "paragraph":
        return (
          <p key={key} className="text-xs leading-relaxed text-slate-300">
            {renderInline(node.children, key)}
          </p>
        );
      case "list": {
        const ListTag = node.ordered ? "ol" : "ul";
        return (
          <ListTag
            key={key}
            className={`${node.ordered ? "list-decimal" : "list-disc"} space-y-1 pl-5 text-xs text-slate-300`}
          >
            {node.items.map((item, itemIdx) => (
              <li key={`${key}-li-${itemIdx}`}>{renderInline(item, `${key}-li-${itemIdx}`)}</li>
            ))}
          </ListTag>
        );
      }
      case "markdown_table":
        return (
          <div key={key} className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/70">
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-slate-400">
                  {node.headers.map((h, hIdx) => (
                    <th key={`${key}-h-${hIdx}`} className="px-3 py-2 font-medium">
                      {renderInline(h, `${key}-h-${hIdx}`)}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60 text-slate-200">
                {node.rows.map((row, rIdx) => (
                  <tr key={`${key}-r-${rIdx}`}>
                    {row.map((cell, cIdx) => (
                      <td key={`${key}-r-${rIdx}-c-${cIdx}`} className="px-3 py-1.5">
                        {renderInline(cell, `${key}-r-${rIdx}-c-${cIdx}`)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        );
      case "callout":
        return (
          <div key={key} className={`space-y-1.5 rounded-lg border px-3.5 py-2.5 text-xs ${calloutClasses(node.kind)}`}>
            {node.title && <p className="font-semibold">{node.title}</p>}
            <div className="space-y-1">{node.children.map((ch, ci) => renderNode(ch, ci, `${key}-c`))}</div>
          </div>
        );
      case "table": {
        const { headers, rows } = resolveContextTable(context, node.from_path ?? node.from, node.columns, node.max_rows);
        if (headers.length === 0 && rows.length === 0) {
          return (
            <p key={key} className="text-[11px] italic text-slate-500">
              No rows available for table <span className="font-mono">{node.from}</span>.
            </p>
          );
        }
        return (
          <div key={key} className="space-y-1">
            {node.caption && <p className="text-[11px] font-medium text-slate-400">{node.caption}</p>}
            <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/70">
              <table className="w-full text-left text-xs">
                <thead>
                  <tr className="border-b border-slate-800 text-slate-400">
                    {headers.map((h) => (
                      <th key={h} className="px-3 py-2 font-mono text-[11px] font-medium">
                        {h}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/60 text-slate-200">
                  {rows.map((row, rIdx) => (
                    <tr key={`${key}-tr-${rIdx}`}>
                      {row.map((cell, cIdx) => (
                        <td key={`${key}-tr-${rIdx}-td-${cIdx}`} className="px-3 py-1.5 font-mono text-[11px]">
                          {cell}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        );
      }
      case "artifact":
      case "diff": {
        const previewUrl = buildArtifactPreviewUrl(node.ref, runId);
        const preview = artifactPreviews[node.ref];
        const artErr = artifactErrors[node.ref];
        const label = node.label || (node.type === "diff" ? "Diff" : "Artifact");
        return (
          <div key={key} className="space-y-2 rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <span className="rounded bg-slate-800 px-1.5 py-0.5 font-mono text-[10px] uppercase text-indigo-300">
                  {node.type}
                </span>
                <span className="font-medium text-slate-200">{label}</span>
                <span className="font-mono text-[11px] text-slate-400">{node.ref}</span>
              </div>
              {previewUrl && (
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={loadingArtifact === node.ref}
                    onClick={() => void handlePreviewArtifact(node.ref)}
                    className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-indigo-300 hover:border-indigo-500 disabled:opacity-50"
                  >
                    {loadingArtifact === node.ref ? "Loading..." : preview ? "Refresh Preview" : "Preview"}
                  </button>
                  <a
                    href={`${previewUrl}?download=true`}
                    rel="noopener noreferrer"
                    className="rounded border border-slate-700 px-2 py-0.5 text-[11px] text-slate-300 hover:border-slate-500"
                  >
                    Download
                  </a>
                </div>
              )}
            </div>
            {artErr && <p className="text-[11px] text-rose-300">{artErr}</p>}
            {preview && (
              <pre className="max-h-64 overflow-auto whitespace-pre-wrap rounded border border-slate-800 bg-slate-950 p-2.5 font-mono text-[11px] text-slate-200">
                {preview.text}
                {preview.truncated ? "\n… (truncated)" : ""}
              </pre>
            )}
          </div>
        );
      }
      case "field": {
        const prop = Object.prototype.hasOwnProperty.call(properties, node.name) ? properties[node.name] : {};
        const isReq = required.has(node.name);
        const label = node.label || (typeof prop.title === "string" ? prop.title : node.name);
        const help = node.help || (typeof prop.description === "string" ? prop.description : "");
        const ptype = prop.type;
        const val = Object.prototype.hasOwnProperty.call(values, node.name) ? values[node.name] : undefined;
        const err = Object.prototype.hasOwnProperty.call(fieldErrors, node.name) ? fieldErrors[node.name] : undefined;
        const inputId = `uidoc-${draftKey}-${node.name}`;
        const readOnly = Boolean(node.readonly);
        const isNum = ptype === "integer" || ptype === "number";
        const isArray = ptype === "array";
        const isObject = ptype === "object";
        const isJsonComplex = isComplexJsonField(schema, prop, val);
        const displayVal = isJsonComplex
          ? typeof val === "string"
            ? val
            : val === undefined || val === null
              ? ""
              : JSON.stringify(val, null, 2)
          : isArray
            ? Array.isArray(val)
              ? val.join(", ")
              : String(val ?? "")
            : val === undefined || val === null
              ? ""
              : typeof val === "object"
                ? JSON.stringify(val, null, 2)
                : String(val);

        return (
          <div key={key} className="space-y-1">
            <label htmlFor={inputId} className="block text-xs font-medium text-slate-200">
              {label}
              {isReq && prop.nullable !== true && <span className="ml-1 text-rose-400">*</span>}
            </label>
            {help && <p className="text-[11px] text-slate-400">{help}</p>}
            {node.multiline || isJsonComplex ? (
              <textarea
                id={inputId}
                rows={compact ? 2 : 3}
                readOnly={readOnly}
                disabled={isLocked}
                placeholder={node.placeholder ?? (isObject ? '{"key": "value"}' : isJsonComplex ? '[{"key": "value"}]' : "")}
                value={displayVal}
                onChange={(e) => updateField(node.name, e.target.value)}
                className={`w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none disabled:opacity-60 ${isJsonComplex ? "font-mono" : ""}`}
              />
            ) : (
              <input
                id={inputId}
                type={isNum ? "number" : "text"}
                step={ptype === "integer" ? "1" : "any"}
                readOnly={readOnly}
                disabled={isLocked}
                placeholder={node.placeholder ?? (isArray ? "Comma-separated values" : "")}
                value={displayVal}
                onChange={(e) => updateField(node.name, e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none disabled:opacity-60"
              />
            )}
            {err && <p className="text-[11px] text-rose-300">{err}</p>}
          </div>
        );
      }
      case "choice": {
        const prop = Object.prototype.hasOwnProperty.call(properties, node.name) ? properties[node.name] : {};
        const isReq = required.has(node.name);
        const label = node.label || (typeof prop.title === "string" ? prop.title : node.name);
        const help = node.help || (typeof prop.description === "string" ? prop.description : "");
        const options = Array.isArray(node.options)
          ? node.options
          : Array.isArray(prop.enum)
            ? prop.enum
            : [];
        const err = Object.prototype.hasOwnProperty.call(fieldErrors, node.name) ? fieldErrors[node.name] : undefined;
        const val = Object.prototype.hasOwnProperty.call(values, node.name) ? values[node.name] : undefined;

        if (node.mode === "multi") {
          const selected = new Set(Array.isArray(val) ? val.map((v) => String(v)) : []);
          return (
            <fieldset key={key} className="space-y-1.5">
              <legend className="text-xs font-medium text-slate-200">
                {label}
                {isReq && <span className="ml-1 text-rose-400">*</span>}
              </legend>
              {help && <p className="text-[11px] text-slate-400">{help}</p>}
              <div className="flex flex-wrap gap-2">
                {options.map((opt) => {
                  const s = String(opt);
                  const checked = selected.has(s);
                  return (
                    <label
                      key={s}
                      className={`flex cursor-pointer items-center gap-1.5 rounded-lg border px-2.5 py-1 text-xs transition ${
                        checked
                          ? "border-indigo-500 bg-indigo-950/70 text-indigo-200"
                          : "border-slate-700 bg-slate-950 text-slate-300 hover:border-slate-500"
                      }`}
                    >
                      <input
                        type="checkbox"
                        disabled={isLocked}
                        checked={checked}
                        onChange={(e) => {
                          const next = new Set(selected);
                          if (e.target.checked) next.add(s);
                          else next.delete(s);
                          updateField(node.name, Array.from(next));
                        }}
                      />
                      <span>{s}</span>
                    </label>
                  );
                })}
              </div>
              {err && <p className="text-[11px] text-rose-300">{err}</p>}
            </fieldset>
          );
        }

        const selectId = `uidoc-${draftKey}-${node.name}`;
        return (
          <div key={key} className="space-y-1">
            <label htmlFor={selectId} className="block text-xs font-medium text-slate-200">
              {label}
              {isReq && <span className="ml-1 text-rose-400">*</span>}
            </label>
            {help && <p className="text-[11px] text-slate-400">{help}</p>}
            <select
              id={selectId}
              disabled={isLocked}
              value={val === undefined || val === null ? "" : String(val)}
              onChange={(e) => updateField(node.name, e.target.value)}
              className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-white focus:border-indigo-500 focus:outline-none disabled:opacity-60"
            >
              <option value="">Select an option...</option>
              {options.map((opt) => {
                const s = String(opt);
                return (
                  <option key={s} value={s}>
                    {s}
                  </option>
                );
              })}
            </select>
            {err && <p className="text-[11px] text-rose-300">{err}</p>}
          </div>
        );
      }
      case "confirm": {
        const prop = Object.prototype.hasOwnProperty.call(properties, node.name) ? properties[node.name] : {};
        const label = node.label || node.name;
        const help = node.help || "";
        const approveLbl = node.approve_label || "Approve";
        const rejectLbl = node.reject_label || "Reject";
        const currentVal = Object.prototype.hasOwnProperty.call(values, node.name) ? values[node.name] : undefined;
        const err = Object.prototype.hasOwnProperty.call(fieldErrors, node.name) ? fieldErrors[node.name] : undefined;
        const instantGate = isInstantApprovalGate(node, waitKind, surface, nodes);

        return (
          <div key={key} className="space-y-2 rounded-lg border border-slate-800 bg-slate-950/60 p-3">
            <p className="text-xs font-medium text-slate-200">{label}</p>
            {help && <p className="text-[11px] text-slate-400">{help}</p>}
            <div className="flex flex-wrap gap-2">
              <button
                type="button"
                disabled={isLocked}
                onClick={() => {
                  const next = { ...values, [node.name]: true };
                  updateField(node.name, true);
                  if (instantGate) {
                    submitValues(next, "approved");
                  }
                }}
                className={`rounded-lg px-3.5 py-1.5 text-xs font-medium transition disabled:opacity-50 ${
                  currentVal === true
                    ? "bg-emerald-600 text-white ring-2 ring-emerald-400/60"
                    : "bg-emerald-700 text-white hover:bg-emerald-600"
                }`}
              >
                {submitting && instantGate ? "Submitting..." : approveLbl}
              </button>
              <button
                type="button"
                disabled={isLocked}
                onClick={() => {
                  const next = { ...values, [node.name]: false };
                  updateField(node.name, false);
                  if (instantGate) {
                    submitValues(next, "rejected");
                  }
                }}
                className={`rounded-lg px-3.5 py-1.5 text-xs font-medium transition disabled:opacity-50 ${
                  currentVal === false
                    ? "bg-rose-600 text-white ring-2 ring-rose-400/60"
                    : "border border-rose-700 bg-rose-950/70 text-rose-200 hover:bg-rose-900"
                }`}
              >
                {submitting && instantGate ? "Submitting..." : rejectLbl}
              </button>
              {prop.nullable === true && !instantGate && (
                <button
                  type="button"
                  disabled={isLocked}
                  onClick={() => updateField(node.name, null)}
                  className={`rounded-lg border px-2.5 py-1.5 text-xs transition disabled:opacity-50 ${
                    currentVal === null || currentVal === undefined
                      ? "border-slate-500 bg-slate-800 text-white"
                      : "border-slate-700 text-slate-400 hover:border-slate-500"
                  }`}
                >
                  Unset
                </button>
              )}
            </div>
            {err && <p className="text-[11px] text-rose-300">{err}</p>}
          </div>
        );
      }
      default:
        return null;
    }
  }

  return (
    <div className={compact ? "space-y-3" : "space-y-4"}>
      {settledReceipt && (
        <div
          role="status"
          className="rounded-lg border border-amber-700/70 bg-amber-950/50 px-3.5 py-2.5 text-xs text-amber-200 space-y-1"
        >
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-semibold">Wait settled</span>
            <span className={`rounded px-1.5 py-0.5 text-[11px] font-medium ${waitStatusBadgeClass(settledReceipt.status)}`}>
              {settledReceipt.status}
            </span>
            {settledReceipt.decision && <span className="font-mono text-[11px]">decision: {settledReceipt.decision}</span>}
          </div>
          <p>{settledReceipt.message}</p>
          {(settledReceipt.resolved_by_actor || settledReceipt.resolved_at) && (
            <p className="font-mono text-[11px] text-amber-300/90">
              {settledReceipt.resolved_by_actor ? `Resolved by ${settledReceipt.resolved_by_actor}` : "Resolved"}
              {settledReceipt.resolved_at ? ` at ${settledReceipt.resolved_at}` : ""}
            </p>
          )}
          <p className="text-[11px] text-amber-300/80">Your unsent draft values below were kept intact for reference.</p>
        </div>
      )}

      {bodiesRedacted ? (
        <div className="rounded-lg border border-purple-800/80 bg-purple-950/40 px-3.5 py-3 text-xs text-purple-200 space-y-1">
          <p className="font-semibold">Wait prompt and form details are redacted</p>
          <p className="text-purple-200/80">
            Your current role lacks <span className="font-mono">evidence.bodies</span> for this execution. Metadata and
            authorized actions remain available.
          </p>
        </div>
      ) : (
        <>
          {promptText && <p className="text-xs font-medium text-slate-100 whitespace-pre-wrap">{promptText}</p>}
          {nodes.length === 0 && uiDocText && (
            <pre className="whitespace-pre-wrap rounded-lg border border-slate-800 bg-slate-950 p-3 text-xs text-slate-200">
              {uiDocText}
            </pre>
          )}
        </>
      )}

      <form onSubmit={handleFormSubmit} className={compact ? "space-y-3" : "space-y-4"}>
        {!bodiesRedacted && !rawJsonMode && nodes.map((n, idx) => renderNode(n, idx, "node"))}

        {!bodiesRedacted && (rawJsonMode || !hasAnyControl) && (
          <div className="space-y-1">
            <label className="block text-xs font-medium text-slate-200">JSON Response Payload</label>
            <textarea
              rows={compact ? 3 : 5}
              disabled={isLocked}
              value={rawJsonText}
              onChange={(e) => {
                setRawJsonText(e.target.value);
                rawJsonDraftsRef.current.set(draftKey, e.target.value);
              }}
              className="w-full rounded-lg border border-slate-700 bg-slate-950 p-2.5 font-mono text-xs text-slate-100 focus:border-indigo-500 focus:outline-none disabled:opacity-60"
            />
            {rawJsonError && <p className="text-[11px] text-rose-300">{rawJsonError}</p>}
          </div>
        )}

        <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
          <div className="flex flex-wrap items-center gap-2">
            {showSubmit && (
              <button
                type="submit"
                disabled={isLocked}
                className="rounded-lg bg-indigo-600 px-4 py-1.5 text-xs font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
              >
                {submitting ? "Submitting..." : submitLabel || (surface === "app_start" ? "Launch Run" : "Submit Response")}
              </button>
            )}
            {onCancelWait && surface !== "app_start" && (
              <button
                type="button"
                disabled={isLocked}
                onClick={() => void onCancelWait()}
                className="rounded-lg border border-slate-700 px-3 py-1.5 text-xs text-slate-300 hover:border-rose-600 hover:text-rose-200 disabled:opacity-50"
              >
                Cancel Wait
              </button>
            )}
          </div>
          {!bodiesRedacted && hasAnyControl && surface !== "app_start" && (
            <button
              type="button"
              onClick={() => {
                if (!rawJsonMode) {
                  const { payload } = buildValidatedPayload(values, schema);
                  setRawJsonText(JSON.stringify(payload, null, 2));
                }
                setRawJsonMode((v) => !v);
              }}
              className="text-[11px] text-slate-400 hover:text-slate-200"
            >
              {rawJsonMode ? "Switch to Form" : "Edit as JSON"}
            </button>
          )}
        </div>
      </form>
    </div>
  );
}
