import type { UiDocAst, UiDocAstNode, WaitConflictDetail, WaitRecord } from "./types";

const FORBIDDEN_PATH_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const SAFE_IDENT_RE = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,63}$/;
const MAX_TABLE_ROWS = 200;
const MAX_TABLE_COLUMNS = 24;
const MAX_CELL_CHARS = 512;

export function isPlainObject(val: unknown): val is Record<string, unknown> {
  return typeof val === "object" && val !== null && !Array.isArray(val);
}

/** Validate that a Markdown link URL uses only http:// or https:// without unsafe characters. */
export function isSafeHttpUrl(url: string): boolean {
  const clean = url.trim();
  if (!clean || /[\x00-\x1f\x7f\s{}<>'"\\`]/.test(clean) || /%(?:0[ad]|00)/i.test(clean)) {
    return false;
  }
  try {
    const parsed = new URL(clean);
    return (parsed.protocol === "http:" || parsed.protocol === "https:") && Boolean(parsed.host);
  } catch {
    return false;
  }
}

/** Validate a relative output:path or run:// artifact ref against traversal and control bytes. */
export function parseArtifactRef(ref: string): { scheme: "output" | "run"; relPath: string } | null {
  const clean = ref.trim();
  if (!clean || /[\x00-\x1f\x7f\\#]/.test(clean) || /%(?:2f|5c|2e|00)/i.test(clean)) {
    return null;
  }
  if (clean.startsWith("output:")) {
    const rel = clean.slice("output:".length);
    if (!rel || rel.startsWith("/") || rel.endsWith("/") || rel.includes(":")) return null;
    const segs = rel.split("/");
    if (segs.some((s) => !s || s === "." || s === "..")) return null;
    return { scheme: "output", relPath: rel };
  }
  if (clean.startsWith("run://")) {
    const noQuery = clean.split("?", 1)[0];
    const parts = noQuery.slice("run://".length).split("/");
    if (parts.length < 7 || parts.some((s) => !s || s === "." || s === "..")) return null;
    return { scheme: "run", relPath: parts.slice(6).join("/") };
  }
  return null;
}

/** Build a safe read-only preview URL for an output: artifact ref bound to a specific run_id. */
export function buildArtifactPreviewUrl(ref: string, runId?: string | null): string | null {
  const parsed = parseArtifactRef(ref);
  if (!parsed) return null;
  if (parsed.scheme === "output") {
    if (!runId || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(runId) || runId.includes("..")) {
      return null;
    }
    const encodedPath = parsed.relPath
      .split("/")
      .map((s) => encodeURIComponent(s))
      .join("/");
    return `/api/v1/evidence/runs/${encodeURIComponent(runId)}/outputs/${encodedPath}`;
  }
  return null;
}

/** Resolve bounded, prototype-safe table rows from wait context for `<Table from="..." />`. */
export function resolveContextTable(
  context: unknown,
  fromPath: string | string[],
  columns?: string[],
  maxRows = MAX_TABLE_ROWS,
): { headers: string[]; rows: string[][] } {
  const segs = Array.isArray(fromPath)
    ? fromPath.map((s) => String(s).trim()).filter(Boolean)
    : String(fromPath)
        .split(".")
        .map((s) => s.trim())
        .filter(Boolean);
  if (segs.length === 0) return { headers: [], rows: [] };
  for (const seg of segs) {
    if (FORBIDDEN_PATH_KEYS.has(seg.toLowerCase()) || !SAFE_IDENT_RE.test(seg) || (seg.startsWith("__") && seg.endsWith("__"))) {
      return { headers: [], rows: [] };
    }
  }
  const safeCols = (columns ?? [])
    .slice(0, MAX_TABLE_COLUMNS)
    .filter((c) => !FORBIDDEN_PATH_KEYS.has(c.toLowerCase()) && SAFE_IDENT_RE.test(c) && !(c.startsWith("__") && c.endsWith("__")));
  const capRows = Math.max(1, Math.min(Number.isFinite(maxRows) ? Math.floor(maxRows) : MAX_TABLE_ROWS, MAX_TABLE_ROWS));

  let cur: unknown = context;
  for (let i = 0; i < segs.length; i++) {
    if (!isPlainObject(cur)) return { headers: safeCols, rows: [] };
    const seg = segs[i];
    if (i === 0 && seg === "context" && !Object.prototype.hasOwnProperty.call(cur, seg)) {
      continue;
    }
    if (!Object.prototype.hasOwnProperty.call(cur, seg)) {
      return { headers: safeCols, rows: [] };
    }
    cur = cur[seg];
  }
  if (!Array.isArray(cur)) return { headers: safeCols, rows: [] };

  let headers = safeCols;
  if (headers.length === 0) {
    const seen: string[] = [];
    for (const row of cur.slice(0, capRows)) {
      if (!isPlainObject(row)) continue;
      for (const k of Object.keys(row)) {
        if (
          !FORBIDDEN_PATH_KEYS.has(k.toLowerCase()) &&
          SAFE_IDENT_RE.test(k) &&
          !(k.startsWith("__") && k.endsWith("__")) &&
          !seen.includes(k)
        ) {
          seen.push(k);
          if (seen.length >= MAX_TABLE_COLUMNS) break;
        }
      }
      if (seen.length >= MAX_TABLE_COLUMNS) break;
    }
    headers = seen;
  }

  const rows: string[][] = [];
  for (const row of cur.slice(0, capRows)) {
    if (!isPlainObject(row)) continue;
    rows.push(
      headers.map((col) => {
        if (!Object.prototype.hasOwnProperty.call(row, col)) return "";
        const val = row[col];
        if (val === null || val === undefined) return "";
        const txt = typeof val === "object" ? JSON.stringify(val) : String(val);
        return txt.slice(0, MAX_CELL_CHARS);
      }),
    );
  }
  return { headers, rows };
}

/** Resolve local JSON pointer `#/$defs/...` and unwrap single nullable `anyOf`/`oneOf` or `type: [T, "null"]` schemas. */
export function resolveSchemaProperty(
  rootSchema: Record<string, unknown> | null | undefined,
  propSchema: Record<string, unknown> | null | undefined,
  depth = 0,
): Record<string, unknown> {
  if (!isPlainObject(propSchema) || depth > 8) return {};
  let cur: Record<string, unknown> = { ...propSchema };
  if (typeof cur.$ref === "string" && cur.$ref.startsWith("#/") && isPlainObject(rootSchema)) {
    const parts = cur.$ref
      .slice(2)
      .split("/")
      .map((p) => p.replace(/~1/g, "/").replace(/~0/g, "~"));
    let target: unknown = rootSchema;
    for (const part of parts) {
      if (FORBIDDEN_PATH_KEYS.has(part.toLowerCase()) || !isPlainObject(target) || !Object.prototype.hasOwnProperty.call(target, part)) {
        target = null;
        break;
      }
      target = target[part];
    }
    if (isPlainObject(target)) {
      const rest = { ...cur };
      delete rest.$ref;
      cur = resolveSchemaProperty(rootSchema, { ...target, ...rest }, depth + 1);
    }
  }
  if (Array.isArray(cur.type)) {
    const types = cur.type.map((t) => String(t));
    const nonNullTypes = types.filter((t) => t !== "null");
    if (nonNullTypes.length === 1 && nonNullTypes.length < types.length) {
      cur = { ...cur, type: nonNullTypes[0], nullable: true };
    }
  }
  for (const unionKey of ["anyOf", "oneOf"] as const) {
    const variants = cur[unionKey];
    if (Array.isArray(variants)) {
      const nonNull = variants.filter((v) => isPlainObject(v) && v.type !== "null") as Record<string, unknown>[];
      const hasNull = variants.some((v) => isPlainObject(v) && v.type === "null");
      if (nonNull.length === 1 && hasNull) {
        const inner = resolveSchemaProperty(rootSchema, nonNull[0], depth + 1);
        const rest = { ...cur };
        delete rest[unionKey];
        return { ...inner, ...rest, nullable: true };
      }
    }
  }
  return cur;
}

/** Extract root object schema properties and required field set, filtering prototype-unsafe keys. */
export function extractSchemaProperties(schema: Record<string, unknown> | null | undefined): {
  properties: Record<string, Record<string, unknown>>;
  required: Set<string>;
} {
  if (!isPlainObject(schema)) {
    return { properties: Object.create(null) as Record<string, Record<string, unknown>>, required: new Set<string>() };
  }
  const eff = resolveSchemaProperty(schema, schema);
  const rawProps = isPlainObject(eff.properties) ? eff.properties : {};
  const properties = Object.create(null) as Record<string, Record<string, unknown>>;
  for (const [k, v] of Object.entries(rawProps)) {
    if (FORBIDDEN_PATH_KEYS.has(k.toLowerCase())) continue;
    if (isPlainObject(v)) {
      properties[k] = resolveSchemaProperty(schema, v);
    }
  }
  const required = new Set<string>(
    Array.isArray(eff.required)
      ? eff.required.map((r) => String(r)).filter((r) => !FORBIDDEN_PATH_KEYS.has(r.toLowerCase()))
      : [],
  );
  return { properties, required };
}

/** Return true iff a `<Confirm>` node acts as an instant-submit approval gate (not a regular boolean toggle). */
export function isInstantApprovalGate(
  node: UiDocAstNode,
  waitKind: string | undefined,
  surface: "inline" | "full" | "app_start",
  allNodes: UiDocAstNode[],
): boolean {
  if (node.type !== "confirm") return false;
  if (surface === "app_start" || waitKind !== "approval") return false;
  if (node.name !== "approved") return false;
  const confirmCount = allNodes.filter((n) => n.type === "confirm").length;
  return confirmCount === 1;
}

/** Return true when the generic Submit button should be displayed for the rendered AST nodes. */
export function shouldShowSubmitButton(opts: {
  nodes: UiDocAstNode[];
  waitKind?: string;
  surface: "inline" | "full" | "app_start";
  rawJsonMode: boolean;
  bodiesRedacted: boolean;
}): boolean {
  if (opts.bodiesRedacted) return false;
  if (opts.rawJsonMode || opts.surface === "app_start") return true;
  const hasInstantGate = opts.nodes.some((n) => isInstantApprovalGate(n, opts.waitKind, opts.surface, opts.nodes));
  return !hasInstantGate;
}

/** Return true when a schema property should render as a formatted JSON textarea (object or array of objects, resolving $ref). */
export function isComplexJsonField(
  rootSchema: Record<string, unknown> | null | undefined,
  prop: Record<string, unknown>,
  val: unknown,
): boolean {
  if (prop.type === "object") return true;
  if (prop.type !== "array") return false;
  if (Array.isArray(val) && val.some((item) => typeof item === "object" && item !== null)) {
    return true;
  }
  if (isPlainObject(prop.items)) {
    const resolvedItems = resolveSchemaProperty(rootSchema, prop.items);
    if (resolvedItems.type === "object") return true;
  }
  return false;
}

/** Build effective AST nodes: use compiled AST when available, else generate fallback controls from schema. */
export function resolveRenderNodes(
  ast: UiDocAst | null | undefined,
  schema: Record<string, unknown> | null | undefined,
): UiDocAstNode[] {
  if (ast && Array.isArray(ast.nodes) && ast.nodes.length > 0) {
    return ast.nodes;
  }
  const { properties, required } = extractSchemaProperties(schema);
  const ordered = [...Array.from(required).filter((k) => k in properties), ...Object.keys(properties).filter((k) => !required.has(k))];
  return ordered.map((name): UiDocAstNode => {
    const prop = properties[name];
    const label = typeof prop.title === "string" && prop.title ? prop.title : name;
    if (prop.type === "boolean") {
      return {
        type: "confirm",
        name,
        label,
        approve_label: "Approve",
        reject_label: "Reject",
        generated: true,
      };
    }
    if (Array.isArray(prop.enum) && prop.enum.length > 0) {
      return {
        type: "choice",
        name,
        mode: "single",
        label,
        options: prop.enum,
        generated: true,
      };
    }
    if (prop.type === "array" && isPlainObject(prop.items) && Array.isArray(prop.items.enum) && prop.items.enum.length > 0) {
      return {
        type: "choice",
        name,
        mode: "multi",
        label,
        options: prop.items.enum,
        generated: true,
      };
    }
    return {
      type: "field",
      name,
      label,
      multiline: false,
      readonly: false,
      generated: true,
    };
  });
}

/** Build initial form values from schema defaults without clobbering existing user draft values (`keepDraft`). */
export function buildInitialFormValues(
  schema: Record<string, unknown> | null | undefined,
  existingDraft?: Record<string, unknown>,
): Record<string, unknown> {
  const { properties } = extractSchemaProperties(schema);
  const out: Record<string, unknown> = {};
  for (const [name, prop] of Object.entries(properties)) {
    if (FORBIDDEN_PATH_KEYS.has(name.toLowerCase())) continue;
    if (existingDraft && Object.prototype.hasOwnProperty.call(existingDraft, name)) {
      out[name] = existingDraft[name];
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(prop, "default")) {
      out[name] = prop.default;
    } else if (prop.type === "array") {
      out[name] = prop.nullable === true ? undefined : [];
    } else if (prop.type === "boolean") {
      out[name] = undefined;
    } else if (prop.type === "object") {
      out[name] = "";
    } else {
      out[name] = "";
    }
  }
  return out;
}

/** Validate and coerce UI form state into a schema-clean JSON payload, returning field errors if any. */
export function buildValidatedPayload(
  values: Record<string, unknown>,
  schema: Record<string, unknown> | null | undefined,
): { payload: Record<string, unknown>; errors: Record<string, string> } {
  const { properties, required } = extractSchemaProperties(schema);
  const payload: Record<string, unknown> = {};
  const errors: Record<string, string> = {};

  for (const [name, prop] of Object.entries(properties)) {
    if (FORBIDDEN_PATH_KEYS.has(name.toLowerCase())) continue;
    const raw = Object.prototype.hasOwnProperty.call(values, name) ? values[name] : undefined;
    const isReq = required.has(name);
    const isNullable = prop.nullable === true;
    const ptype = prop.type;

    if (ptype === "boolean") {
      if (typeof raw === "boolean") {
        payload[name] = raw;
      } else if (raw === null && isNullable) {
        payload[name] = null;
      } else if (isReq) {
        if (isNullable) {
          payload[name] = null;
        } else {
          errors[name] = "Please choose an option.";
        }
      }
      continue;
    }

    if (ptype === "integer" || ptype === "number") {
      const trimmed = raw === undefined || raw === null ? "" : String(raw).trim();
      if (trimmed === "") {
        const hasNonNullDefault = prop.default !== undefined && prop.default !== null;
        if (isReq) {
          if (isNullable) {
            payload[name] = null;
          } else {
            errors[name] = `A valid ${ptype} is required.`;
          }
        } else if (hasNonNullDefault && raw !== undefined) {
          if (isNullable) {
            payload[name] = null;
          } else {
            errors[name] = `A valid ${ptype} is required.`;
          }
        }
        continue;
      }
      const num = typeof raw === "number" ? raw : Number(trimmed);
      if (!Number.isFinite(num) || (ptype === "integer" && !Number.isInteger(num))) {
        errors[name] = `Enter a valid finite ${ptype}.`;
        continue;
      }
      if (typeof prop.minimum === "number" && num < prop.minimum) {
        errors[name] = `Must be at least ${prop.minimum}.`;
        continue;
      }
      if (typeof prop.maximum === "number" && num > prop.maximum) {
        errors[name] = `Must be at most ${prop.maximum}.`;
        continue;
      }
      if (Array.isArray(prop.enum) && prop.enum.length > 0 && !prop.enum.includes(num)) {
        errors[name] = "Select one of the allowed options.";
        continue;
      }
      payload[name] = num;
      continue;
    }

    if (ptype === "object") {
      if (raw === null && isNullable) {
        payload[name] = null;
        continue;
      }
      if (isPlainObject(raw)) {
        payload[name] = raw;
        continue;
      }
      const trimmed = raw === undefined || raw === null ? "" : String(raw).trim();
      if (trimmed === "") {
        const hasNonNullDefault = prop.default !== undefined && prop.default !== null;
        if (isReq) {
          if (isNullable) {
            payload[name] = null;
          } else {
            errors[name] = "A valid JSON object is required.";
          }
        } else if (hasNonNullDefault && raw !== undefined) {
          if (isNullable) {
            payload[name] = null;
          } else {
            errors[name] = "A valid JSON object is required.";
          }
        }
        continue;
      }
      try {
        const parsed = JSON.parse(trimmed) as unknown;
        if (!isPlainObject(parsed)) {
          errors[name] = "Enter a valid JSON object.";
          continue;
        }
        payload[name] = parsed;
      } catch {
        errors[name] = "Enter a valid JSON object.";
      }
      continue;
    }

    if (ptype === "array") {
      if (raw === null && isNullable) {
        payload[name] = null;
        continue;
      }
      if (raw === undefined || (typeof raw === "string" && raw.trim() === "")) {
        const minItems = typeof prop.minItems === "number" ? prop.minItems : 0;
        const hasNonEmptyDefault = Array.isArray(prop.default) && prop.default.length > 0;
        if (isReq) {
          if (isNullable) {
            payload[name] = null;
          } else if (minItems > 0) {
            errors[name] = `Select at least ${minItems} item(s).`;
          } else {
            payload[name] = [];
          }
        } else if (hasNonEmptyDefault && raw !== undefined) {
          if (isNullable) {
            payload[name] = null;
          } else if (minItems === 0) {
            payload[name] = [];
          } else {
            errors[name] = `Select at least ${minItems} item(s).`;
          }
        }
        continue;
      }
      const itemSchema = isPlainObject(prop.items) ? resolveSchemaProperty(schema, prop.items) : null;
      const itemType = itemSchema?.type;
      let arr: unknown[];
      if (Array.isArray(raw)) {
        arr = raw;
      } else if (typeof raw === "string") {
        const trimmed = raw.trim();
        if (itemType === "object" || trimmed.startsWith("[")) {
          try {
            const parsed = JSON.parse(trimmed) as unknown;
            if (!Array.isArray(parsed)) {
              errors[name] = "Enter a valid JSON array.";
              continue;
            }
            arr = parsed;
          } catch {
            if (itemType === "object") {
              errors[name] = "Enter a valid JSON array of objects.";
              continue;
            }
            arr = trimmed
              .split(",")
              .map((s) => s.trim())
              .filter(Boolean);
          }
        } else {
          arr = trimmed
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);
        }
      } else {
        arr = [];
      }
      const minItems = typeof prop.minItems === "number" ? prop.minItems : 0;
      const maxItems = typeof prop.maxItems === "number" ? prop.maxItems : null;
      if (arr.length === 0) {
        const hasNonEmptyDefault = Array.isArray(prop.default) && prop.default.length > 0;
        if (isReq) {
          if (minItems > 0) {
            if (isNullable) {
              payload[name] = null;
            } else {
              errors[name] = `Select at least ${minItems} item(s).`;
            }
          } else {
            payload[name] = [];
          }
        } else if (hasNonEmptyDefault) {
          if (isNullable) {
            payload[name] = null;
          } else if (minItems === 0) {
            payload[name] = [];
          } else {
            errors[name] = `Select at least ${minItems} item(s).`;
          }
        }
        continue;
      }
      if (minItems > 0 && arr.length < minItems) {
        errors[name] = `Select at least ${minItems} item(s).`;
        continue;
      }
      if (maxItems !== null && arr.length > maxItems) {
        errors[name] = `Select at most ${maxItems} item(s).`;
        continue;
      }
      if (itemSchema && Array.isArray(itemSchema.enum) && itemSchema.enum.length > 0) {
        const itemEnum = itemSchema.enum;
        const mapped: unknown[] = [];
        let invalid = false;
        for (const item of arr) {
          const found = itemEnum.find((opt) => String(opt) === String(item));
          if (found === undefined) {
            invalid = true;
            break;
          }
          mapped.push(found);
        }
        if (invalid) {
          errors[name] = "All selected items must be allowed options.";
          continue;
        }
        payload[name] = mapped;
        continue;
      }
      if (itemType === "integer" || itemType === "number") {
        const nums: number[] = [];
        let bad = false;
        for (const item of arr) {
          let n: number;
          if (typeof item === "number") {
            n = item;
          } else if (typeof item === "string") {
            const s = item.trim();
            if (!s) {
              bad = true;
              break;
            }
            n = Number(s);
          } else {
            bad = true;
            break;
          }
          if (!Number.isFinite(n) || (itemType === "integer" && !Number.isInteger(n))) {
            bad = true;
            break;
          }
          nums.push(n);
        }
        if (bad) {
          errors[name] = `All items must be valid finite ${itemType} values.`;
          continue;
        }
        payload[name] = nums;
        continue;
      }
      if (itemType === "boolean") {
        const bools: boolean[] = [];
        let bad = false;
        for (const item of arr) {
          if (typeof item === "boolean") {
            bools.push(item);
          } else if (String(item).trim().toLowerCase() === "true") {
            bools.push(true);
          } else if (String(item).trim().toLowerCase() === "false") {
            bools.push(false);
          } else {
            bad = true;
            break;
          }
        }
        if (bad) {
          errors[name] = "All items must be boolean (true/false) values.";
          continue;
        }
        payload[name] = bools;
        continue;
      }
      if (itemType === "object") {
        if (!arr.every((item) => isPlainObject(item))) {
          errors[name] = "All items must be JSON objects.";
          continue;
        }
      }
      payload[name] = arr;
      continue;
    }

    // String / enum / fallback
    const strVal = raw === undefined || raw === null ? "" : String(raw);
    if (strVal === "") {
      const hasNonEmptyDefault = typeof prop.default === "string" && prop.default.length > 0;
      const minLen = typeof prop.minLength === "number" ? prop.minLength : 0;
      const hasPattern = typeof prop.pattern === "string" && prop.pattern.length > 0;
      const hasEnum = Array.isArray(prop.enum) && prop.enum.length > 0;
      if (isReq) {
        if (isNullable) {
          payload[name] = null;
        } else {
          errors[name] = "This field is required.";
        }
      } else if (hasNonEmptyDefault && raw !== undefined) {
        if (isNullable) {
          payload[name] = null;
        } else if (minLen === 0 && !hasPattern && !hasEnum) {
          payload[name] = "";
        } else {
          errors[name] = "This field cannot be empty.";
        }
      }
      continue;
    }
    if (Array.isArray(prop.enum) && prop.enum.length > 0) {
      const matched = prop.enum.find((opt) => String(opt) === strVal);
      if (matched === undefined) {
        errors[name] = "Select one of the allowed options.";
        continue;
      }
      payload[name] = matched;
      continue;
    }
    payload[name] = strVal;
  }

  return { payload, errors };
}

/** Map any wait status (including future statuses like `withdrawn` or `superseded`) to Tailwind badge classes. */
export function waitStatusBadgeClass(status: string): string {
  switch (status) {
    case "active":
      return "bg-amber-950/90 text-amber-200 ring-1 ring-amber-600/50";
    case "approved":
    case "answered":
      return "bg-emerald-950/80 text-emerald-300 ring-1 ring-emerald-700/50";
    case "rejected":
      return "bg-rose-950/80 text-rose-300 ring-1 ring-rose-700/50";
    case "timed_out":
      return "bg-orange-950/80 text-orange-300 ring-1 ring-orange-700/50";
    case "cancelled":
    case "withdrawn":
    case "superseded":
    default:
      return "bg-slate-800 text-slate-300 ring-1 ring-slate-700";
  }
}

/** Extract a structured conflict receipt from an ApiError (409) or WaitRecord when settled elsewhere. */
export function parseConflictReceipt(detail: unknown, fallbackMessage?: string): WaitConflictDetail {
  if (isPlainObject(detail)) {
    return {
      wait_id: typeof detail.wait_id === "string" ? detail.wait_id : undefined,
      status: typeof detail.status === "string" ? detail.status : "settled",
      decision: typeof detail.decision === "string" ? detail.decision : null,
      resolved_at: typeof detail.resolved_at === "string" ? detail.resolved_at : null,
      resolved_by_actor: typeof detail.resolved_by_actor === "string" ? detail.resolved_by_actor : null,
      message: typeof detail.message === "string" ? detail.message : fallbackMessage || "This wait has already been settled.",
    };
  }
  return {
    status: "settled",
    message: typeof detail === "string" && detail.trim() ? detail : fallbackMessage || "This wait has already been settled.",
  };
}

/** Merge a WaitRecord returned by POST /resolve with the previously loaded WaitRecord so compiled ui_doc_ast is not wiped. */
export function mergeResolvedWait(prev: WaitRecord, next: WaitRecord): WaitRecord {
  if (!next.bodies_redacted && next.ui_doc_ast === undefined && prev.ui_doc_ast !== undefined) {
    return { ...next, ui_doc_ast: prev.ui_doc_ast };
  }
  return next;
}

/** Build a receipt banner object from an already-settled WaitRecord. */
export function receiptFromWait(wait: WaitRecord): WaitConflictDetail | null {
  if (wait.status === "active") return null;
  return {
    wait_id: wait.wait_id,
    status: wait.status,
    decision: wait.decision ?? null,
    resolved_at: wait.resolved_at ?? null,
    resolved_by_actor: wait.bodies_redacted ? null : (wait.resolved_by_actor ?? null),
    message: `Wait ${wait.wait_id} is ${wait.status}${wait.decision ? ` (${wait.decision})` : ""}.`,
  };
}
