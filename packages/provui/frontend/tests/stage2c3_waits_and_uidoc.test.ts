import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import {
  ApiError,
  fetchExecutionSteer,
  fetchWaitDetail,
  fetchWaits,
  formatErrorDetail,
  postExecutionSteer,
  resolveWait,
  resumeExecution,
  streamSse,
  streamWaitEvents,
} from "../src/api.ts";
import type { LiveFeedItem, UiDocAst, UiDocAstNode, WaitRecord, WaitSseEvent } from "../src/types.ts";
import {
  buildArtifactPreviewUrl,
  buildInitialFormValues,
  buildValidatedPayload,
  extractSchemaProperties,
  isComplexJsonField,
  isInstantApprovalGate,
  isSafeHttpUrl,
  mergeResolvedWait,
  parseArtifactRef,
  parseConflictReceipt,
  receiptFromWait,
  resolveContextTable,
  resolveRenderNodes,
  resolveSchemaProperty,
  shouldShowSubmitButton,
  waitStatusBadgeClass,
} from "../src/uiDocModel.ts";
import { buildBreadcrumbs, parseRoute, waitPath, waitsListPath } from "../src/urlState.ts";
import { WaitEventsBus } from "../src/waitEventsBus.ts";

const FRONTEND_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");

describe("urlState /waits routing", () => {
  it("parses /waits list route with filter query params", () => {
    const r = parseRoute("/waits", "?status=approved&kind=form&required_role=compliance&execution_id=exec-9", "user");
    assert.equal(r.section, "waits");
    assert.equal(r.role, "user");
    assert.equal(r.waitId, null);
    assert.equal(r.waitStatus, "approved");
    assert.equal(r.waitKind, "form");
    assert.equal(r.waitRole, "compliance");
    assert.equal(r.waitExecutionId, "exec-9");
    const crumbs = buildBreadcrumbs(r);
    assert.deepEqual(
      crumbs.map((c) => c.label),
      ["Home", "Approvals & Forms"],
    );
  });

  it("parses /waits/:waitId detail route and builds bookmarkable links", () => {
    const path = waitPath("w-abc_123");
    assert.equal(path, "/waits/w-abc_123");
    const r = parseRoute(path, "", "compliance");
    assert.equal(r.section, "waits");
    assert.equal(r.role, "compliance");
    assert.equal(r.waitId, "w-abc_123");
    const crumbs = buildBreadcrumbs(r);
    assert.deepEqual(
      crumbs.map((c) => c.label),
      ["Home", "Approvals & Forms", "w-abc_123"],
    );
  });

  it("builds filtered /waits query strings cleanly", () => {
    assert.equal(waitsListPath({}), "/waits");
    assert.equal(waitsListPath({ status: "active" }), "/waits?status=active");
    assert.equal(
      waitsListPath({ status: "all", kind: "approval", requiredRole: "finance", executionId: "exec-1" }),
      "/waits?status=all&kind=approval&required_role=finance&execution_id=exec-1",
    );
  });
});

describe("uiDocModel safety and pure-data helpers", () => {
  it("isSafeHttpUrl allows http/https and rejects javascript/data/control chars", () => {
    assert.equal(isSafeHttpUrl("https://example.com/docs?x=1#top"), true);
    assert.equal(isSafeHttpUrl("http://localhost:8010/waits"), true);
    assert.equal(isSafeHttpUrl("javascript:alert(1)"), false);
    assert.equal(isSafeHttpUrl("data:text/html,<script>alert(1)</script>"), false);
    assert.equal(isSafeHttpUrl("vbscript:msgbox(1)"), false);
    assert.equal(isSafeHttpUrl("file:///etc/passwd"), false);
    assert.equal(isSafeHttpUrl("https://example.com/a%0ab"), false);
    assert.equal(isSafeHttpUrl("https://example.com/a%0db"), false);
    assert.equal(isSafeHttpUrl("https://example.com/a%00b"), false);
    assert.equal(isSafeHttpUrl('https://example.com/a"b'), false);
    assert.equal(isSafeHttpUrl(""), false);
  });

  it("parseArtifactRef and buildArtifactPreviewUrl block traversal, control bytes, and bad run IDs", () => {
    assert.deepEqual(parseArtifactRef("output:reports/diff.patch"), {
      scheme: "output",
      relPath: "reports/diff.patch",
    });
    assert.equal(
      buildArtifactPreviewUrl("output:reports/diff.patch", "run-123"),
      "/api/v1/evidence/runs/run-123/outputs/reports/diff.patch",
    );
    assert.equal(
      buildArtifactPreviewUrl("output:dir name/file+1.txt", "run-123"),
      "/api/v1/evidence/runs/run-123/outputs/dir%20name/file%2B1.txt",
    );
    assert.equal(parseArtifactRef("output:../secret.txt"), null);
    assert.equal(parseArtifactRef("output:%2e%2e/secret.txt"), null);
    assert.equal(parseArtifactRef("output:%2E%2E/etc/passwd"), null);
    assert.equal(parseArtifactRef("output:a%00b.txt"), null);
    assert.equal(parseArtifactRef("output:foo:bar.txt"), null);
    assert.equal(buildArtifactPreviewUrl("output:%2e%2e/secret.txt", "run-1"), null);
    assert.equal(parseArtifactRef("output:a/%2f/b"), null);
    assert.equal(parseArtifactRef("output:a/%2F/b"), null);
    assert.equal(parseArtifactRef("output:a/%5c/b"), null);
    assert.equal(parseArtifactRef("output:a\\b"), null);
    assert.equal(parseArtifactRef("output:a/./b"), null);
    assert.equal(parseArtifactRef("output:a//b"), null);
    assert.equal(parseArtifactRef("output:trailing/"), null);
    assert.equal(parseArtifactRef("output:bad\x00file.txt"), null);
    assert.equal(parseArtifactRef("output:/etc/passwd"), null);
    assert.equal(buildArtifactPreviewUrl("output:ok.txt", "../bad"), null);
    assert.equal(buildArtifactPreviewUrl("output:ok.txt", "run..1"), null);
    assert.equal(buildArtifactPreviewUrl("output:ok.txt", "r".repeat(129)), null);
    assert.equal(buildArtifactPreviewUrl("output:ok.txt", null), null);
    assert.deepEqual(parseArtifactRef("run://org/dom/dev/run-1/v1/output/file.txt?at=1"), {
      scheme: "run",
      relPath: "file.txt",
    });
    assert.equal(parseArtifactRef("run://org/dom/dev/run-1/v1/output/file.txt#frag"), null);
    assert.equal(parseArtifactRef("run://org/dom/dev/run-1/v1/output"), null);
    assert.equal(parseArtifactRef("run://org/dom/dev/run-1/v1/../file.txt"), null);
    assert.equal(buildArtifactPreviewUrl("run://org/dom/dev/run-1/v1/output/file.txt", "run-1"), null);
  });

  it("resolveContextTable blocks prototype/dunder keys, inherited props, and enforces row/column/cell bounds", () => {
    const proto = { secret: "leaked" };
    const rowWithProto = Object.assign(Object.create(proto) as Record<string, unknown>, {
      id: 1,
      name: "a".repeat(800),
      meta: { k: "v" },
      __class__: "hidden",
    });
    const ctx = {
      items: [rowWithProto, { id: 2, name: "second", extra: true }],
    };
    const r1 = resolveContextTable(ctx, "context.items", ["id", "name", "meta", "secret", "__class__"], 1);
    assert.deepEqual(r1.headers, ["id", "name", "meta", "secret"]);
    assert.equal(r1.rows.length, 1);
    assert.equal(r1.rows[0][0], "1");
    assert.equal(r1.rows[0][1].length, 512);
    assert.equal(r1.rows[0][2], '{"k":"v"}');
    // Inherited prototype property must NOT be read.
    assert.equal(r1.rows[0][3], "");

    // Array fromPath works too.
    assert.equal(resolveContextTable(ctx, ["context", "items"], ["id"]).rows.length, 2);

    // Bounds: max 200 rows, max 24 columns, maxRows <= 0 / NaN clamped safely.
    const bigRow: Record<string, number> = {};
    for (let i = 0; i < 30; i++) bigRow[`c${i}`] = i;
    const bigCtx = { rows: Array.from({ length: 250 }, () => ({ ...bigRow })) };
    const bounded = resolveContextTable(bigCtx, "rows", undefined, 500);
    assert.equal(bounded.headers.length, 24);
    assert.equal(bounded.rows.length, 200);
    assert.equal(resolveContextTable(bigCtx, "rows", ["c0"], 0).rows.length, 1);
    assert.equal(resolveContextTable(bigCtx, "rows", ["c0"], Number.NaN).rows.length, 200);

    // Prototype pollution and dunder attempts return empty headers/rows.
    assert.deepEqual(resolveContextTable(ctx, "__proto__.polluted"), { headers: [], rows: [] });
    assert.deepEqual(resolveContextTable(ctx, "constructor.prototype"), { headers: [], rows: [] });
    assert.deepEqual(resolveContextTable(ctx, "__class__.x"), { headers: [], rows: [] });
    assert.deepEqual(resolveContextTable(ctx, "items", ["__proto__", "constructor", "id"]).headers, ["id"]);
  });

  it("resolveSchemaProperty unwraps $ref, ~0/~1 escaping, cyclic refs, and nullable unions/arrays", () => {
    const schema: Record<string, unknown> = {
      type: "object",
      $defs: {
        "Tier/A~1": { type: "string", enum: ["gold", "silver"] },
        CycleA: { $ref: "#/$defs/CycleB" },
        CycleB: { $ref: "#/$defs/CycleA" },
      },
      properties: {
        tier: { anyOf: [{ $ref: "#/$defs/Tier~1A~01" }, { type: "null" }], title: "Customer Tier" },
        note: { oneOf: [{ type: "string" }, { type: "null" }] },
        count: { type: ["integer", "null"] },
        cycle: { $ref: "#/$defs/CycleA" },
        badRef: { $ref: "#/$defs/__proto__/x" },
      },
      required: ["tier"],
    };
    const resolvedTier = resolveSchemaProperty(schema, (schema.properties as Record<string, Record<string, unknown>>).tier);
    assert.equal(resolvedTier.type, "string");
    assert.deepEqual(resolvedTier.enum, ["gold", "silver"]);
    assert.equal(resolvedTier.title, "Customer Tier");
    assert.equal(resolvedTier.nullable, true);

    const resolvedNote = resolveSchemaProperty(schema, (schema.properties as Record<string, Record<string, unknown>>).note);
    assert.equal(resolvedNote.type, "string");
    assert.equal(resolvedNote.nullable, true);

    const resolvedCount = resolveSchemaProperty(schema, (schema.properties as Record<string, Record<string, unknown>>).count);
    assert.equal(resolvedCount.type, "integer");
    assert.equal(resolvedCount.nullable, true);

    // Cyclic $ref terminates safely at depth cap without throwing.
    const resolvedCycle = resolveSchemaProperty(schema, (schema.properties as Record<string, Record<string, unknown>>).cycle);
    assert.deepEqual(resolvedCycle, {});

    // Prototype ref does not resolve.
    const resolvedBad = resolveSchemaProperty(schema, (schema.properties as Record<string, Record<string, unknown>>).badRef);
    assert.equal(resolvedBad.type, undefined);

    const extracted = extractSchemaProperties(schema);
    assert.equal(extracted.required.has("tier"), true);
    assert.deepEqual(extracted.properties.tier.enum, ["gold", "silver"]);
  });

  it("filters __proto__, constructor, and prototype schema keys without mutating prototypes", () => {
    const maliciousSchema: Record<string, unknown> = JSON.parse(
      '{"type":"object","properties":{"__proto__":{"type":"string"},"constructor":{"type":"string"},"prototype":{"type":"string"},"safe":{"type":"string"}},"required":["__proto__","constructor","safe"]}',
    );
    const { properties, required } = extractSchemaProperties(maliciousSchema);
    assert.deepEqual(Object.keys(properties), ["safe"]);
    assert.equal(required.has("__proto__"), false);
    assert.equal(required.has("constructor"), false);
    assert.equal(required.has("safe"), true);

    const init = buildInitialFormValues(maliciousSchema);
    assert.deepEqual(Object.keys(init), ["safe"]);

    const res = buildValidatedPayload({ safe: "ok" }, maliciousSchema);
    assert.deepEqual(res.errors, {});
    assert.deepEqual(res.payload, { safe: "ok" });
  });

  it("isInstantApprovalGate and shouldShowSubmitButton protect non-approval and multi-confirm forms", () => {
    const singleApproval: UiDocAstNode[] = [
      { type: "field", name: "note", multiline: false, readonly: false },
      { type: "confirm", name: "approved", label: "Approve?" },
    ];
    assert.equal(isInstantApprovalGate(singleApproval[1], "approval", "full", singleApproval), true);
    assert.equal(
      shouldShowSubmitButton({
        nodes: singleApproval,
        waitKind: "approval",
        surface: "full",
        rawJsonMode: false,
        bodiesRedacted: false,
      }),
      false,
    );

    // Non-approval form wait with a boolean confirm MUST NOT auto-submit and MUST show Submit.
    assert.equal(isInstantApprovalGate(singleApproval[1], "form", "full", singleApproval), false);
    assert.equal(
      shouldShowSubmitButton({
        nodes: singleApproval,
        waitKind: "form",
        surface: "full",
        rawJsonMode: false,
        bodiesRedacted: false,
      }),
      true,
    );

    // Approval wait with two confirm nodes MUST NOT auto-submit and MUST show Submit.
    const twoConfirms: UiDocAstNode[] = [
      { type: "confirm", name: "approved", label: "Approve?" },
      { type: "confirm", name: "notify_team", label: "Notify?" },
    ];
    assert.equal(isInstantApprovalGate(twoConfirms[0], "approval", "full", twoConfirms), false);
    assert.equal(isInstantApprovalGate(twoConfirms[1], "approval", "full", twoConfirms), false);
    assert.equal(
      shouldShowSubmitButton({
        nodes: twoConfirms,
        waitKind: "approval",
        surface: "full",
        rawJsonMode: false,
        bodiesRedacted: false,
      }),
      true,
    );

    // Non-`"approved"` confirm on an approval wait MUST NOT instant-submit and MUST show Submit.
    const customConfirm: UiDocAstNode[] = [{ type: "confirm", name: "ack", label: "Ack?" }];
    assert.equal(isInstantApprovalGate(customConfirm[0], "approval", "full", customConfirm), false);
    assert.equal(
      shouldShowSubmitButton({
        nodes: customConfirm,
        waitKind: "approval",
        surface: "full",
        rawJsonMode: false,
        bodiesRedacted: false,
      }),
      true,
    );

    // rawJsonMode: true on single-confirm approval wait MUST show Submit.
    assert.equal(
      shouldShowSubmitButton({
        nodes: singleApproval,
        waitKind: "approval",
        surface: "full",
        rawJsonMode: true,
        bodiesRedacted: false,
      }),
      true,
    );

    // app_start always shows Submit and never instant-submits; bodiesRedacted never shows Submit.
    assert.equal(isInstantApprovalGate(singleApproval[1], "approval", "app_start", singleApproval), false);
    assert.equal(
      shouldShowSubmitButton({
        nodes: singleApproval,
        waitKind: "approval",
        surface: "app_start",
        rawJsonMode: false,
        bodiesRedacted: false,
      }),
      true,
    );
    assert.equal(
      shouldShowSubmitButton({
        nodes: singleApproval,
        waitKind: "form",
        surface: "full",
        rawJsonMode: false,
        bodiesRedacted: true,
      }),
      false,
    );
  });

  it("resolveRenderNodes prefers compiled AST and generates fallback controls from schema", () => {
    const schema = {
      type: "object",
      properties: {
        note: { type: "string" },
        approved: { type: "boolean", title: "Approve query?" },
        env: { type: "string", enum: ["dev", "prod"] },
        tags: { type: "array", items: { type: "string", enum: ["a", "b"] } },
      },
      required: ["approved", "env"],
    };
    const fallback = resolveRenderNodes(null, schema);
    assert.deepEqual(
      fallback.map((n) => [n.type, "name" in n ? n.name : ""]),
      [
        ["confirm", "approved"],
        ["choice", "env"],
        ["field", "note"],
        ["choice", "tags"],
      ],
    );

    const ast: UiDocAst = {
      version: 1,
      nodes: [{ type: "paragraph", children: [{ type: "text", text: "Hi" }] }],
    };
    assert.equal(resolveRenderNodes(ast, schema), ast.nodes);
  });

  it("buildInitialFormValues keeps falsy user drafts across SSE refreshes (keepDraft)", () => {
    const schema = {
      type: "object",
      properties: {
        reason: { type: "string", default: "default reason" },
        count: { type: "integer", default: 5 },
        approved: { type: "boolean", default: true },
        tags: { type: "array" },
        extra: { type: "string", default: "keep-me" },
      },
    };
    const first = buildInitialFormValues(schema);
    assert.deepEqual(first, { reason: "default reason", count: 5, approved: true, tags: [], extra: "keep-me" });

    const refreshed = buildInitialFormValues(schema, {
      reason: "",
      count: 0,
      approved: false,
      extra: undefined,
    });
    assert.equal(refreshed.reason, "");
    assert.equal(refreshed.count, 0);
    assert.equal(refreshed.approved, false);
    assert.equal(refreshed.extra, undefined);
    assert.deepEqual(refreshed.tags, []);
  });

  it("buildValidatedPayload handles objects, typed arrays, nullable required fields, falsy values, and invalid inputs", () => {
    const schema = {
      type: "object",
      properties: {
        approved: { type: "boolean" },
        limit: { type: "integer", minimum: 0, maximum: 100 },
        ratio: { type: "number" },
        priority: { type: "integer", enum: [1, 2, 3] },
        labels: { type: "array", minItems: 1, maxItems: 2, items: { type: "string", enum: ["x", "y", "z"] } },
        emptyAllowed: { type: "array", minItems: 0 },
        nums: { type: "array", items: { type: "integer" } },
        flags: { type: "array", items: { type: "boolean" } },
        config: { type: "object" },
        rows: { type: "array", items: { type: "object" } },
        nullableNote: { anyOf: [{ type: "string" }, { type: "null" }] },
        nullableCount: { type: ["integer", "null"] },
        nullableBool: { oneOf: [{ type: "boolean" }, { type: "null" }] },
        nullableArrMin1: { anyOf: [{ type: "array", minItems: 1, items: { type: "string" } }, { type: "null" }] },
        nullableArrMin0: { anyOf: [{ type: "array", minItems: 0, items: { type: "string" } }, { type: "null" }] },
        nullableObj: { anyOf: [{ type: "object" }, { type: "null" }] },
        note: { type: "string" },
      },
      required: [
        "approved",
        "limit",
        "priority",
        "labels",
        "emptyAllowed",
        "config",
        "nullableNote",
        "nullableCount",
        "nullableBool",
        "nullableArrMin1",
        "nullableArrMin0",
        "nullableObj",
        "note",
      ],
    };

    const bad = buildValidatedPayload(
      {
        approved: undefined,
        limit: "1.5",
        ratio: "Infinity",
        priority: "9",
        labels: ["x", "invalid"],
        nums: "1, 2.5",
        flags: "true, maybe",
        config: "[1, 2]",
        rows: "not-json",
        note: "",
      },
      schema,
    );
    assert.match(bad.errors.approved, /choose/i);
    assert.match(bad.errors.limit, /finite integer/i);
    assert.match(bad.errors.ratio, /finite number/i);
    assert.match(bad.errors.priority, /allowed options/i);
    assert.match(bad.errors.labels, /allowed options/i);
    assert.match(bad.errors.nums, /finite integer/i);
    assert.match(bad.errors.flags, /boolean/i);
    assert.match(bad.errors.config, /JSON object/i);
    assert.match(bad.errors.rows, /JSON array/i);
    assert.match(bad.errors.note, /required/i);

    // Explicit bounds checks: minimum, maximum, minItems, maxItems, and blank/non-scalar items in numeric arrays.
    const boundsMin = buildValidatedPayload({ limit: -1, labels: [] }, schema);
    assert.match(boundsMin.errors.limit, /at least 0/i);
    assert.match(boundsMin.errors.labels, /at least 1/i);
    const boundsMax = buildValidatedPayload({ limit: 101, labels: ["x", "y", "z"] }, schema);
    assert.match(boundsMax.errors.limit, /at most 100/i);
    assert.match(boundsMax.errors.labels, /at most 2/i);
    for (const badNumArr of [[1, "", 2], [1, "   ", 2], [1, [], 2], [1, true, 2]]) {
      const r = buildValidatedPayload({ nums: badNumArr }, schema);
      assert.match(r.errors.nums, /finite integer/i);
    }

    // Valid payload preserving falsy values (false, 0), objects, typed arrays, and all nullable nulls.
    const ok = buildValidatedPayload(
      {
        approved: false,
        limit: 0,
        ratio: "0.75",
        priority: "2",
        labels: "x, y",
        emptyAllowed: [],
        nums: "1, 2, 3",
        flags: "true, false",
        config: { nested: 1 },
        rows: '[{"a":1},{"b":2}]',
        nullableNote: "",
        nullableCount: "",
        nullableBool: undefined,
        nullableArrMin1: undefined,
        nullableArrMin0: "",
        nullableObj: "",
        note: "Looks good",
      },
      schema,
    );
    assert.deepEqual(ok.errors, {});
    assert.deepEqual(ok.payload, {
      approved: false,
      limit: 0,
      ratio: 0.75,
      priority: 2,
      labels: ["x", "y"],
      emptyAllowed: [],
      nums: [1, 2, 3],
      flags: [true, false],
      config: { nested: 1 },
      rows: [{ a: 1 }, { b: 2 }],
      nullableNote: null,
      nullableCount: null,
      nullableBool: null,
      nullableArrMin1: null,
      nullableArrMin0: null,
      nullableObj: null,
      note: "Looks good",
    });

    // Round-trip buildInitialFormValues -> buildValidatedPayload for required & optional nullable arrays.
    const nullableArrSchema = {
      type: "object",
      properties: {
        reqNullableMin1: { anyOf: [{ type: "array", minItems: 1, items: { type: "string" } }, { type: "null" }] },
        optNullableArr: { anyOf: [{ type: "array", items: { type: "string" } }, { type: "null" }] },
        reqNonNullMin1: { type: "array", minItems: 1, items: { type: "string" } },
      },
      required: ["reqNullableMin1", "reqNonNullMin1"],
    };
    const initNullable = buildInitialFormValues(nullableArrSchema);
    assert.equal(initNullable.reqNullableMin1, undefined);
    assert.equal(initNullable.optNullableArr, undefined);
    assert.deepEqual(initNullable.reqNonNullMin1, []);

    const roundTrip = buildValidatedPayload({ ...initNullable, reqNonNullMin1: ["ok"] }, nullableArrSchema);
    assert.deepEqual(roundTrip.errors, {});
    // Required nullable minItems:1 untouched emits null; optional nullable untouched is omitted!
    assert.deepEqual(roundTrip.payload, { reqNullableMin1: null, reqNonNullMin1: ["ok"] });
    assert.equal("optNullableArr" in roundTrip.payload, false);

    // Unchecking all boxes back to [] on a required nullable minItems:1 array also submits null cleanly.
    const uncheckedBack = buildValidatedPayload({ reqNullableMin1: [], reqNonNullMin1: ["ok"] }, nullableArrSchema);
    assert.deepEqual(uncheckedBack.errors, {});
    assert.deepEqual(uncheckedBack.payload, { reqNullableMin1: null, reqNonNullMin1: ["ok"] });

    // Explicitly clearing optional fields with non-empty defaults emits [] / "" / null or flags constrained fields instead of silently restoring defaults.
    const defaultClearSchema = {
      type: "object",
      properties: {
        conditions: { type: "array", items: { type: "string" }, default: ["allow-prod-delete"] },
        optNullableArr: { anyOf: [{ type: "array", items: { type: "string" } }, { type: "null" }], default: ["preset"] },
        comment: { type: "string", default: "LGTM" },
        optNullableComment: { anyOf: [{ type: "string" }, { type: "null" }], default: "Preset" },
        optNullableRetries: { anyOf: [{ type: "integer" }, { type: "null" }], default: 3 },
        optNullableCfg: { anyOf: [{ type: "object" }, { type: "null" }], default: { force: true } },
        constrainedArr: { type: "array", minItems: 1, items: { type: "string" }, default: ["must-keep"] },
        constrainedStr: { type: "string", enum: ["LGTM", "HOLD"], default: "LGTM" },
        constrainedNum: { type: "integer", default: 3 },
      },
    };
    // Omitted (undefined) optional fields with non-empty defaults remain omitted.
    assert.deepEqual(buildValidatedPayload({}, defaultClearSchema), { payload: {}, errors: {} });

    const clearedDefaults = buildValidatedPayload(
      {
        conditions: [],
        optNullableArr: [],
        comment: "",
        optNullableComment: "",
        optNullableRetries: "",
        optNullableCfg: "",
      },
      defaultClearSchema,
    );
    assert.deepEqual(clearedDefaults.errors, {});
    assert.deepEqual(clearedDefaults.payload, {
      conditions: [],
      optNullableArr: null,
      comment: "",
      optNullableComment: null,
      optNullableRetries: null,
      optNullableCfg: null,
    });
    const clearedArrStr = buildValidatedPayload({ conditions: "", optNullableArr: "" }, defaultClearSchema);
    assert.deepEqual(clearedArrStr.errors, {});
    assert.deepEqual(clearedArrStr.payload, { conditions: [], optNullableArr: null });

    // Clearing non-nullable constrained optional defaults produces explicit errors instead of silently restoring defaults.
    const clearedConstrained = buildValidatedPayload(
      { constrainedArr: [], constrainedStr: "", constrainedNum: "" },
      defaultClearSchema,
    );
    assert.match(clearedConstrained.errors.constrainedArr, /at least 1/i);
    assert.match(clearedConstrained.errors.constrainedStr, /cannot be empty/i);
    assert.match(clearedConstrained.errors.constrainedNum, /valid integer/i);

    // isComplexJsonField resolves $ref on prop.items so list[Model] stays textarea even after typing string drafts.
    const refArrSchema: Record<string, unknown> = {
      type: "object",
      $defs: { Row: { type: "object", properties: { k: { type: "string" } } } },
      properties: { items: { type: "array", items: { $ref: "#/$defs/Row" } } },
    };
    const itemsProp = extractSchemaProperties(refArrSchema).properties.items;
    assert.equal(isComplexJsonField(refArrSchema, itemsProp, '[{"k":"v"}]'), true);
    assert.equal(isComplexJsonField(refArrSchema, itemsProp, []), true);
  });

  it("waitStatusBadgeClass handles known and future statuses safely", () => {
    assert.match(waitStatusBadgeClass("active"), /amber/);
    assert.match(waitStatusBadgeClass("approved"), /emerald/);
    assert.match(waitStatusBadgeClass("rejected"), /rose/);
    assert.match(waitStatusBadgeClass("timed_out"), /orange/);
    assert.match(waitStatusBadgeClass("withdrawn"), /slate/);
    assert.match(waitStatusBadgeClass("superseded"), /slate/);
    assert.match(waitStatusBadgeClass("future_custom_status"), /slate/);
  });

  it("parseConflictReceipt and receiptFromWait build structured receipts and honor bodies_redacted", () => {
    const r = parseConflictReceipt({
      wait_id: "w-1",
      status: "approved",
      decision: "approved",
      resolved_by_actor: "alice",
      resolved_at: "2026-01-01T00:00:00Z",
      message: "Already approved by alice.",
    });
    assert.equal(r.wait_id, "w-1");
    assert.equal(r.status, "approved");
    assert.equal(r.resolved_by_actor, "alice");
    assert.equal(r.message, "Already approved by alice.");

    const activeWait = {
      wait_id: "w-2",
      execution_id: "exec-2",
      kind: "approval",
      status: "active",
      required_roles: [],
      forbid_self_approval: false,
      bodies_redacted: false,
    } as WaitRecord;
    assert.equal(receiptFromWait(activeWait), null);

    const settledWait: WaitRecord = {
      ...activeWait,
      status: "rejected",
      decision: "rejected",
      resolved_by_actor: "bob",
      resolved_at: "2026-01-01T01:00:00Z",
    };
    const rec = receiptFromWait(settledWait);
    assert.ok(rec);
    assert.equal(rec.status, "rejected");
    assert.equal(rec.resolved_by_actor, "bob");

    // Redacted wait MUST null out resolved_by_actor even if present on object.
    const redactedRec = receiptFromWait({ ...settledWait, bodies_redacted: true });
    assert.ok(redactedRec);
    assert.equal(redactedRec.resolved_by_actor, null);
    assert.doesNotMatch(redactedRec.message, /bob/);

    // mergeResolvedWait preserves prev.ui_doc_ast when POST /resolve omits ui_doc_ast, but drops it if bodies_redacted.
    const sampleAst: UiDocAst = {
      version: 1,
      nodes: [{ type: "paragraph", children: [{ type: "text", text: "Keep prose" }] }],
    };
    const prevWithAst: WaitRecord = { ...activeWait, ui_doc_ast: sampleAst };
    const merged = mergeResolvedWait(prevWithAst, settledWait);
    assert.equal(merged.ui_doc_ast, sampleAst);
    const mergedRedacted = mergeResolvedWait(prevWithAst, { ...settledWait, bodies_redacted: true });
    assert.equal(mergedRedacted.ui_doc_ast, undefined);
  });
});

describe("api.ts HITL endpoints, error formatting, and SSE streams", () => {
  it("formatErrorDetail formats strings, objects, FastAPI 422 arrays, and fallbacks", () => {
    assert.equal(formatErrorDetail("bad id", "fallback"), "bad id");
    assert.equal(formatErrorDetail({ message: "Conflict happened" }, "fallback"), "Conflict happened");
    assert.equal(formatErrorDetail({ code: "ERR_X" }, "fallback"), '{"code":"ERR_X"}');
    assert.equal(
      formatErrorDetail([{ loc: ["body", "response"], msg: "field required" }], "fallback"),
      "body.response: field required",
    );
    assert.equal(formatErrorDetail(null, "HTTP 500"), "HTTP 500");
  });

  it("fetchWaits, fetchWaitDetail, resolveWait, steer, and resume encode requests cleanly", async () => {
    const origFetch = globalThis.fetch;
    const calls: Array<{ url: string; method: string; headers: Record<string, string>; body?: string }> = [];
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({
        url: String(input),
        method: init?.method ?? "GET",
        headers: (init?.headers ?? {}) as Record<string, string>,
        body: typeof init?.body === "string" ? init.body : undefined,
      });
      return new Response(JSON.stringify({ ok: true, waits: [], messages: [], grant_id: "g-1" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }) as typeof fetch;

    try {
      await fetchWaits({ status: "active", kind: "form", required_role: "compliance", execution_id: "exec-1", limit: 25 });
      await fetchWaitDetail("w-1");
      await resolveWait("w-1", { decision: "approved", response: { approved: true }, resume: true });
      await fetchExecutionSteer("exec-1");
      await postExecutionSteer("exec-1", "please check totals", {
        idempotencyKey: "idem-42",
        clientSteerId: "cs-42",
      });
      await resumeExecution("exec-1");
    } finally {
      globalThis.fetch = origFetch;
    }

    assert.equal(
      calls[0].url,
      "/api/v1/waits?status=active&execution_id=exec-1&kind=form&required_role=compliance&limit=25",
    );
    assert.equal(calls[1].url, "/api/v1/waits/w-1");
    assert.equal(calls[2].url, "/api/v1/waits/w-1/resolve");
    assert.equal(calls[2].method, "POST");
    assert.deepEqual(JSON.parse(calls[2].body ?? "{}"), {
      decision: "approved",
      response: { approved: true },
      resume: true,
    });
    assert.equal(calls[3].url, "/api/v1/executions/exec-1/steer");
    assert.equal(calls[4].url, "/api/v1/executions/exec-1/steer");
    assert.equal(calls[4].method, "POST");
    assert.equal(calls[4].headers["Content-Type"], "application/json");
    assert.equal(calls[4].headers["Idempotency-Key"], "idem-42");
    assert.deepEqual(JSON.parse(calls[4].body ?? "{}"), {
      body_text: "please check totals",
      client_steer_id: "cs-42",
    });
    assert.equal(calls[5].url, "/api/v1/executions/exec-1/resume");
    assert.equal(calls[5].method, "POST");
  });

  it("preserves structured 409 conflict detail on ApiError instead of [object Object]", async () => {
    const origFetch = globalThis.fetch;
    globalThis.fetch = (async () =>
      new Response(
        JSON.stringify({
          detail: {
            wait_id: "w-race",
            status: "approved",
            decision: "approved",
            resolved_by_actor: "alice",
            message: "Wait w-race was already resolved as approved.",
          },
        }),
        { status: 409, statusText: "Conflict", headers: { "Content-Type": "application/json" } },
      )) as typeof fetch;

    try {
      await assert.rejects(
        () => resolveWait("w-race", { decision: "rejected", response: { approved: false } }),
        (err: unknown) => {
          if (!(err instanceof ApiError)) return false;
          assert.equal(err.status, 409);
          assert.equal(err.message, "Wait w-race was already resolved as approved.");
          assert.equal(parseConflictReceipt(err.detail, err.message).resolved_by_actor, "alice");
          return true;
        },
      );
    } finally {
      globalThis.fetch = origFetch;
    }
  });

  it("streamWaitEvents handles id: fallback, multi-line data, malformed JSON, unsafe id, EOF flush, and query params", async () => {
    const origFetch = globalThis.fetch;
    let seenUrl = "";
    let seenLastEventId: string | undefined;
    const chunks = [
      ": heartbeat\r\n\r\nid: 7\r\nevent: wait_opened\r",
      '\ndata: {"wait_id":"w-7","execution_id":"exec-7",\r\ndata:"payload":{"kind":"form"}}\r\n\r\n',
      "id: bad\nevent: wait_opened\ndata: {not-valid-json\n\n",
      'id: 9007199254740993\nevent: resync\ndata:{"seq":9007199254740993,"reason":"lagged"}\n\n',
      'id: 9\nevent: wait_resolved\ndata: {"wait_id":"w-7","payload":{"status":"approved"}}',
    ];
    const encoder = new TextEncoder();
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const c of chunks) controller.enqueue(encoder.encode(c));
        controller.close();
      },
    });

    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      seenUrl = String(input);
      const hdrs = (init?.headers ?? {}) as Record<string, string>;
      seenLastEventId = hdrs["Last-Event-ID"];
      return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
    }) as typeof fetch;

    const events: WaitSseEvent[] = [];
    let doneCalled = false;
    try {
      await streamWaitEvents(
        {
          onEvent: (ev) => events.push(ev),
          onDone: () => {
            doneCalled = true;
          },
        },
        { after: 3, once: true, lastEventId: 0, executionId: "exec-7" },
      );
    } finally {
      globalThis.fetch = origFetch;
    }

    assert.equal(seenUrl, "/api/v1/waits/events?after=3&execution_id=exec-7&once=true");
    assert.equal(seenLastEventId, undefined);
    assert.equal(doneCalled, true);
    assert.equal(events.length, 3);
    // Frame 1 omits raw.seq so seq MUST come from SSE `id: 7` fallback!
    assert.equal(events[0].seq, 7);
    assert.equal(events[0].event_type, "wait_opened");
    assert.equal(events[0].payload.kind, "form");
    // Unsafe integer id must not be accepted as a safe seq.
    assert.equal(events[1].seq, null);
    assert.equal(events[1].event_type, "resync");
    // Trailing frame at EOF without \n\n is flushed cleanly.
    assert.equal(events[2].seq, 9);
    assert.equal(events[2].event_type, "wait_resolved");

    // Positive lastEventId sends Last-Event-ID header on reconnect.
    let reconnectHeader: string | undefined;
    globalThis.fetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      const hdrs = (init?.headers ?? {}) as Record<string, string>;
      reconnectHeader = hdrs["Last-Event-ID"];
      return new Response("", { status: 200, headers: { "Content-Type": "text/event-stream" } });
    }) as typeof fetch;
    try {
      await streamWaitEvents({ onEvent: () => {} }, { lastEventId: 42 });
    } finally {
      globalThis.fetch = origFetch;
    }
    assert.equal(reconnectHeader, "42");
  });

  it("streamWaitEvents handles HTTP errors (401/403/500), null body, and AbortSignal", async () => {
    const origFetch = globalThis.fetch;
    try {
      for (const [status, body, expectedMsg] of [
        [401, JSON.stringify({ detail: "Expired" }), "Expired"],
        [403, JSON.stringify({ detail: { message: "Denied" } }), "Denied"],
        [500, "plain text error", "Server Error"],
      ] as const) {
        globalThis.fetch = (async () =>
          new Response(body, { status, statusText: status === 500 ? "Server Error" : "Err" })) as typeof fetch;
        let gotErr: Error | null = null;
        let done = false;
        await streamWaitEvents({
          onEvent: () => {},
          onDone: () => {
            done = true;
          },
          onError: (err) => {
            gotErr = err;
          },
        });
        assert.equal(done, false);
        assert.ok(gotErr instanceof ApiError);
        assert.equal((gotErr as ApiError).status, status);
        assert.equal((gotErr as ApiError).message, expectedMsg);
      }

      // Null body calls onDone cleanly.
      globalThis.fetch = (async () => ({ ok: true, status: 200, body: null }) as unknown as Response) as typeof fetch;
      let nullBodyDone = false;
      await streamWaitEvents({
        onEvent: () => {},
        onDone: () => {
          nullBodyDone = true;
        },
      });
      assert.equal(nullBodyDone, true);

      // AbortSignal suppresses onError.
      const ctrl = new AbortController();
      ctrl.abort();
      globalThis.fetch = (async () => {
        throw new DOMException("Aborted", "AbortError");
      }) as typeof fetch;
      let abortErr = false;
      await streamWaitEvents(
        {
          onEvent: () => {},
          onError: () => {
            abortErr = true;
          },
        },
        { signal: ctrl.signal },
      );
      assert.equal(abortErr, false);
    } finally {
      globalThis.fetch = origFetch;
    }
  });

  it("streamSse handles CRLF split across chunk boundaries", async () => {
    const origFetch = globalThis.fetch;
    const encoder = new TextEncoder();
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('data: {"type":"waiting_human","wait_id":"w-9","status":"waiting_human"}\r'));
        controller.enqueue(encoder.encode("\n\r\n"));
        controller.close();
      },
    });
    globalThis.fetch = (async () =>
      new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } })) as typeof fetch;

    const items: LiveFeedItem[] = [];
    try {
      await streamSse("/api/v1/executions/exec-9/events?level=usage", {
        onItem: (it) => items.push(it),
      });
    } finally {
      globalThis.fetch = origFetch;
    }
    assert.equal(items.length, 1);
    assert.equal(items[0].type, "waiting_human");
    assert.equal(items[0].wait_id, "w-9");
  });
});

describe("UiDocRenderer pure-data SSR rendering", () => {
  it("renders AST blocks safely, blocks unsafe URLs, respects bodiesRedacted, receipts, and confirm submit rules", async (t) => {
    const esbuildBin = join(FRONTEND_DIR, "node_modules", ".bin", "esbuild");
    if (!existsSync(esbuildBin)) {
      t.skip("frontend node_modules/esbuild not installed");
      return;
    }
    const cacheRoot = join(FRONTEND_DIR, "node_modules", ".cache");
    mkdirSync(cacheRoot, { recursive: true });
    const tmpDir = mkdtempSync(join(cacheRoot, "uidoc-ssr-"));
    const outFile = join(tmpDir, "UiDocRenderer.mjs");
    try {
      execFileSync(
        esbuildBin,
        [
          join(FRONTEND_DIR, "src", "components", "UiDocRenderer.tsx"),
          "--bundle",
          "--platform=node",
          "--format=esm",
          "--external:react",
          "--external:react-dom",
          `--outfile=${outFile}`,
        ],
        { cwd: FRONTEND_DIR, stdio: "pipe" },
      );

      const reactMod = (await import(pathToFileURL(join(FRONTEND_DIR, "node_modules", "react", "index.js")).href)) as {
        default?: { createElement: (...args: unknown[]) => unknown };
        createElement?: (...args: unknown[]) => unknown;
      };
      const createElement = reactMod.createElement ?? reactMod.default!.createElement;
      const rdomMod = (await import(
        pathToFileURL(join(FRONTEND_DIR, "node_modules", "react-dom", "server.node.js")).href
      )) as {
        default?: { renderToStaticMarkup: (el: unknown) => string };
        renderToStaticMarkup?: (el: unknown) => string;
      };
      const renderToStaticMarkup = rdomMod.renderToStaticMarkup ?? rdomMod.default!.renderToStaticMarkup;
      const { UiDocRenderer } = (await import(pathToFileURL(outFile).href)) as { UiDocRenderer: unknown };

      const fullAst: UiDocAst = {
        version: 1,
        nodes: [
          { type: "heading", level: 1, children: [{ type: "text", text: "Review Query" }] },
          {
            type: "paragraph",
            children: [
              { type: "link", text: "GoodDoc", href: "https://example.com/doc" },
              { type: "text", text: " " },
              { type: "link", text: "BadJs", href: "javascript:alert(1)" },
              { type: "text", text: " " },
              { type: "link", text: "BadData", href: "data:text/html,boom" },
            ],
          },
          { type: "list", ordered: false, items: [[{ type: "code", code: "SELECT 1" }]] },
          {
            type: "markdown_table",
            headers: [[{ type: "text", text: "Col" }]],
            rows: [[[{ type: "text", text: "Val" }]]],
          },
          {
            type: "callout",
            kind: "warning",
            title: "Careful",
            children: [{ type: "paragraph", children: [{ type: "text", text: "Check totals." }] }],
          },
          { type: "table", from: "context.rows", columns: ["id", "amount"] },
          { type: "table", from: "context.missing" },
          { type: "artifact", ref: "output:reports/summary.txt", label: "Summary" },
          { type: "diff", ref: "output:../escape.patch", label: "Escaped" },
          { type: "field", name: "config", label: "Config JSON" },
          { type: "field", name: "items", label: "Ref Items" },
          { type: "choice", name: "tier", mode: "single", label: "Tier", options: ["gold", "silver"] },
          { type: "choice", name: "tags", mode: "multi", label: "Tags", options: ["a", "b"] },
          { type: "confirm", name: "ack", label: "Acknowledge" },
          { type: "unknown_future_node", text: "UNKNOWN_NODE_SENTINEL" } as unknown as UiDocAstNode,
        ],
      };

      const schema = {
        type: "object",
        $defs: {
          Row: { type: "object", properties: { k: { type: "string" } } },
        },
        properties: {
          config: { type: "object", default: { retries: 2 } },
          items: { type: "array", items: { $ref: "#/$defs/Row" } },
          tier: { type: "string", enum: ["gold", "silver"] },
          tags: { type: "array", items: { type: "string", enum: ["a", "b"] } },
          ack: { type: "boolean" },
        },
        required: ["ack"],
      };

      // 1. Full non-approval form: safe link gets <a>, unsafe links become inert <span>, all AST nodes render, object/$ref array render JSON textarea, Submit button is visible!
      const htmlForm = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-1",
          surface: "full",
          ast: fullAst,
          schema,
          context: { rows: [{ id: 1, amount: 42 }] },
          runId: "run-ssr-1",
          promptText: "Please review",
          waitKind: "form",
          onSubmit: () => {},
        }),
      );
      assert.match(htmlForm, /href="https:\/\/example\.com\/doc"[^>]*rel="noopener noreferrer"/);
      assert.doesNotMatch(htmlForm, /javascript:/i);
      assert.doesNotMatch(htmlForm, /data:text\/html/i);
      assert.match(htmlForm, /<span>BadJs<\/span>/);
      assert.match(htmlForm, /<span>BadData<\/span>/);
      assert.match(htmlForm, /Review Query/);
      assert.match(htmlForm, /SELECT 1/);
      assert.match(htmlForm, /<th[^>]*><span>Col<\/span><\/th>/);
      assert.match(htmlForm, /<td[^>]*><span>Val<\/span><\/td>/);
      assert.match(htmlForm, /Check totals\./);
      assert.match(htmlForm, /<th[^>]*>amount<\/th>/);
      assert.match(htmlForm, /<td[^>]*>42<\/td>/);
      assert.match(htmlForm, /No rows available for table/);
      assert.match(htmlForm, /\/api\/v1\/evidence\/runs\/run-ssr-1\/outputs\/reports\/summary\.txt\?download=true/);
      assert.doesNotMatch(htmlForm, /escape\.patch\?download=true/);
      assert.match(htmlForm, /&quot;retries&quot;: 2/);
      assert.doesNotMatch(htmlForm, /\[object Object\]/);
      assert.match(htmlForm, /<textarea[^>]*id="uidoc-w-ssr-1-items"/);
      assert.match(htmlForm, /<select[^>]*id="uidoc-w-ssr-1-tier"[^>]*>.*gold.*silver/s);
      assert.match(htmlForm, /type="checkbox"[^>]*\/?><span>a<\/span>/);
      assert.match(htmlForm, /Acknowledge/);
      assert.match(htmlForm, /Approve/);
      assert.match(htmlForm, /Reject/);
      assert.match(htmlForm, /Submit Response/);
      assert.doesNotMatch(htmlForm, /unknown_future_node|UNKNOWN_NODE_SENTINEL/);

      // 2. Approval gate with single <Confirm name="approved">: hides generic Submit button.
      const htmlApproval = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-app",
          surface: "full",
          ast: { version: 1, nodes: [{ type: "confirm", name: "approved", label: "Approve?" }] },
          schema: { type: "object", properties: { approved: { type: "boolean" } }, required: ["approved"] },
          waitKind: "approval",
          onSubmit: () => {},
        }),
      );
      assert.match(htmlApproval, /Approve/);
      assert.match(htmlApproval, /Reject/);
      assert.doesNotMatch(htmlApproval, /Submit Response/);

      // 3. bodiesRedacted=true hides prompt, uiDocText, AST controls, JSON editor, Submit, and Edit as JSON, while keeping Cancel Wait.
      const htmlRedacted = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-red",
          surface: "full",
          ast: fullAst,
          uiDocText: "SECRET_UIDOC",
          promptText: "SECRET_PROMPT",
          schema,
          bodiesRedacted: true,
          waitKind: "form",
          onSubmit: () => {},
          onCancelWait: () => {},
        }),
      );
      assert.match(htmlRedacted, /Wait prompt and form details are redacted/);
      assert.doesNotMatch(htmlRedacted, /SECRET_PROMPT/);
      assert.doesNotMatch(htmlRedacted, /SECRET_UIDOC/);
      assert.doesNotMatch(htmlRedacted, /Review Query/);
      assert.doesNotMatch(htmlRedacted, /Submit Response/);
      assert.doesNotMatch(htmlRedacted, /Edit as JSON/);
      assert.doesNotMatch(htmlRedacted, /JSON Response Payload|<textarea/);
      assert.match(htmlRedacted, /Cancel Wait/);

      // 3b. bodiesRedacted=true with no AST/schema (hasAnyControl === false) MUST also hide the raw JSON textarea.
      const htmlRedactedNoControls = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-red-nocontrols",
          surface: "full",
          ast: null,
          schema: null,
          bodiesRedacted: true,
          waitKind: "form",
          onSubmit: () => {},
          onCancelWait: () => {},
        }),
      );
      assert.match(htmlRedactedNoControls, /Wait prompt and form details are redacted/);
      assert.doesNotMatch(htmlRedactedNoControls, /JSON Response Payload|<textarea/);
      assert.doesNotMatch(htmlRedactedNoControls, /Submit Response/);
      assert.match(htmlRedactedNoControls, /Cancel Wait/);

      // 4. settledReceipt renders role="status" receipt banner and disables controls.
      const htmlSettled = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-set",
          surface: "inline",
          schema: { type: "object", properties: { note: { type: "string" } } },
          waitKind: "form",
          settledReceipt: {
            wait_id: "w-ssr-set",
            status: "approved",
            decision: "approved",
            resolved_by_actor: "alice",
            resolved_at: "2026-01-01T00:00:00Z",
            message: "Settled elsewhere.",
          },
          onSubmit: () => {},
        }),
      );
      assert.match(htmlSettled, /role="status"/);
      assert.match(htmlSettled, /Settled elsewhere\./);
      assert.match(htmlSettled, /Resolved by alice/);
      assert.match(htmlSettled, /disabled=""/);

      // 5. Redacted settledReceipt omits "Resolved by".
      const htmlRedactedReceipt = renderToStaticMarkup(
        createElement(UiDocRenderer, {
          draftKey: "w-ssr-set-red",
          surface: "inline",
          schema: { type: "object", properties: { note: { type: "string" } } },
          waitKind: "form",
          settledReceipt: {
            wait_id: "w-ssr-set-red",
            status: "approved",
            decision: "approved",
            resolved_by_actor: null,
            resolved_at: "2026-01-01T00:00:00Z",
            message: "Wait w-ssr-set-red is approved.",
          },
          onSubmit: () => {},
        }),
      );
      assert.doesNotMatch(htmlRedactedReceipt, /Resolved by/);
      assert.match(htmlRedactedReceipt, /Resolved at 2026-01-01T00:00:00Z/);
    } finally {
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

describe("WaitEventsBus single-stream per-tab fan-out", () => {
  it("fans out events and connection status to multiple subscribers and cleans up on unsubscribe", () => {
    const bus = new WaitEventsBus();
    const seenA: WaitSseEvent[] = [];
    const seenB: WaitSseEvent[] = [];
    const statuses: boolean[] = [];

    const unsubA = bus.subscribe((ev) => seenA.push(ev));
    const unsubB = bus.subscribe((ev) => seenB.push(ev));
    const unsubStatus = bus.subscribeStatus((st) => statuses.push(st));

    assert.deepEqual(statuses, [false]);
    bus.setConnected(true);
    bus.setConnected(true); // duplicate status ignored
    assert.deepEqual(statuses, [false, true]);
    assert.equal(bus.getConnected(), true);

    const ev: WaitSseEvent = {
      seq: 1,
      event_type: "wait_opened",
      wait_id: "w-1",
      execution_id: "exec-1",
      payload: {},
      raw: {},
    };
    bus.publish(ev);
    assert.equal(seenA.length, 1);
    assert.equal(seenB.length, 1);

    unsubA();
    unsubStatus();
    bus.publish({ ...ev, seq: 2, event_type: "wait_resolved" });
    bus.setConnected(false);
    assert.equal(seenA.length, 1);
    assert.equal(seenB.length, 2);
    assert.deepEqual(statuses, [false, true]);
    unsubB();
  });
});
