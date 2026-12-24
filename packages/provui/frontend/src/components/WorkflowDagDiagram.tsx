import { useEffect, useId, useMemo, useRef, useState } from "react";

import type { EvalSweepDag, EvalSweepDagEdge } from "../types";

export type DagNodeKind = "root" | "dependent" | "standalone";

export interface ParsedDagNode {
  id: string;
  kind: DagNodeKind;
  depends_on: string[];
  inputs: string[];
}

export interface ParsedDagResult {
  nodes: ParsedDagNode[];
  edges: EvalSweepDagEdge[];
  order: string[];
  layers: string[][];
  warnings: string[];
  mermaid: string;
}

export interface WorkflowDagDiagramProps {
  /** Authoritative DAG returned by GET /evals/config or POST /evals/lint. */
  serverDag?: EvalSweepDag | null;
  /** Live sweep.yaml source for instant preview while editing. */
  yamlText?: string | null;
  /** Fallback directed edges (e.g. recorded parent -> child run edges). */
  fallbackEdges?: EvalSweepDagEdge[];
  /** Optional friendly display labels keyed by node ID. */
  nodeLabels?: Record<string, string>;
  /** Optional run count badges keyed by node ID. */
  nodeRunCounts?: Record<string, number>;
  /** Header title. */
  title?: string;
  /** Optional subtitle text shown under the title. */
  subtitle?: string;
  /** Empty-state text when no nodes are present. */
  emptyMessage?: string;
  /** Optional click handler when a user selects a DAG node. */
  onSelectNode?: (nodeId: string) => void;
  /** Render slightly tighter vertical padding when embedded in a 2-column card. */
  compact?: boolean;
}

function stripYamlScalar(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return "";
  if (trimmed.startsWith('"') || trimmed.startsWith("'")) {
    const quote = trimmed[0];
    let i = 1;
    while (i < trimmed.length) {
      if (quote === '"' && trimmed[i] === "\\" && i + 1 < trimmed.length) {
        i += 2;
        continue;
      }
      if (quote === "'" && trimmed[i] === "'" && trimmed[i + 1] === "'") {
        i += 2;
        continue;
      }
      if (trimmed[i] === quote) {
        const rest = trimmed.slice(i + 1).trim();
        if (!rest || rest.startsWith("#")) {
          return trimmed.slice(1, i).trim();
        }
        break;
      }
      i += 1;
    }
  }
  const commentIdx = trimmed.indexOf(" #");
  return (commentIdx >= 0 ? trimmed.slice(0, commentIdx) : trimmed).trim();
}

function parseInlineYamlList(raw: string): string[] {
  const inside = raw.trim();
  if (!inside) return [];
  return inside
    .split(",")
    .map((item) => stripYamlScalar(item))
    .filter(Boolean);
}

const MERMAID_RESERVED_IDS = new Set([
  "end",
  "subgraph",
  "graph",
  "flowchart",
  "class",
  "classdef",
  "style",
  "click",
  "default",
  "linkstyle",
  "direction",
]);

function mermaidNodeId(questionId: string): string {
  let safe = questionId.replace(/[^A-Za-z0-9_]/g, "_");
  if (!safe || /^[0-9]/.test(safe) || MERMAID_RESERVED_IDS.has(safe.toLowerCase())) {
    safe = `q_${safe}`;
  }
  return safe;
}

export function buildMermaidFlowchart(
  nodes: ReadonlyArray<{ id: string; kind: DagNodeKind }>,
  edges: ReadonlyArray<EvalSweepDagEdge>,
  nodeLabels?: Record<string, string>,
): string {
  const lines: string[] = ["flowchart TD"];
  const idMap = new Map<string, string>();
  const usedIds = new Set<string>();
  const byKind: Record<DagNodeKind, string[]> = {
    root: [],
    dependent: [],
    standalone: [],
  };

  for (const node of nodes) {
    const base = mermaidNodeId(node.id);
    let mid = base;
    let suffix = 2;
    while (usedIds.has(mid)) {
      mid = `${base}_${suffix}`;
      suffix += 1;
    }
    usedIds.add(mid);
    idMap.set(node.id, mid);
    const display = (nodeLabels?.[node.id] ?? node.id).replace(/"/g, "'");
    lines.push(`    ${mid}["${display}"]`);
    byKind[node.kind].push(mid);
  }

  for (const edge of edges) {
    const fromId = idMap.get(edge.from);
    const toId = idMap.get(edge.to);
    if (fromId && toId) {
      lines.push(`    ${fromId} --> ${toId}`);
    }
  }

  lines.push("    classDef root fill:#dcfce7,stroke:#16a34a,color:#14532d");
  lines.push("    classDef dependent fill:#dbeafe,stroke:#2563eb,color:#1e3a8a");
  lines.push("    classDef standalone fill:#f1f5f9,stroke:#64748b,color:#1e293b");
  for (const kind of ["root", "dependent", "standalone"] as const) {
    if (byKind[kind].length > 0) {
      lines.push(`    class ${byKind[kind].join(",")} ${kind}`);
    }
  }
  return lines.join("\n");
}

function finalizeDagGraph(
  rawNodes: Array<{ id: string; depends_on: string[]; inputs: string[] }>,
  existingMermaid?: string | null,
  nodeLabels?: Record<string, string>,
): ParsedDagResult {
  const warnings: string[] = [];
  const deduped: Array<{ id: string; depends_on: string[]; inputs: string[] }> = [];
  const byId = new Map<string, { id: string; depends_on: string[]; inputs: string[] }>();
  const orderIndex = new Map<string, number>();

  for (const node of rawNodes) {
    if (!node.id) continue;
    if (byId.has(node.id)) {
      warnings.push(`Duplicate question ID "${node.id}" ignored in preview.`);
      continue;
    }
    const clean = {
      id: node.id,
      depends_on: Array.from(new Set(node.depends_on.filter(Boolean))),
      inputs: node.inputs.filter(Boolean),
    };
    orderIndex.set(clean.id, deduped.length);
    byId.set(clean.id, clean);
    deduped.push(clean);
  }

  const validDeps = new Map<string, string[]>();
  const childrenMap = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  for (const node of deduped) {
    validDeps.set(node.id, []);
    childrenMap.set(node.id, []);
    inDegree.set(node.id, 0);
  }

  for (const node of deduped) {
    for (const dep of node.depends_on) {
      if (dep === node.id) {
        warnings.push(`Question "${node.id}" cannot depend on itself.`);
        continue;
      }
      if (!byId.has(dep)) {
        warnings.push(`Question "${node.id}" depends on unknown question "${dep}".`);
        continue;
      }
      validDeps.get(node.id)!.push(dep);
      childrenMap.get(dep)!.push(node.id);
      inDegree.set(node.id, (inDegree.get(node.id) ?? 0) + 1);
    }
  }

  // Kahn's topological sort preserving declaration order for ties.
  const ready = deduped
    .map((n) => n.id)
    .filter((id) => (inDegree.get(id) ?? 0) === 0)
    .sort((a, b) => (orderIndex.get(a) ?? 0) - (orderIndex.get(b) ?? 0));

  const order: string[] = [];
  while (ready.length > 0) {
    const cur = ready.shift()!;
    order.push(cur);
    for (const child of childrenMap.get(cur) ?? []) {
      const nextDeg = (inDegree.get(child) ?? 0) - 1;
      inDegree.set(child, nextDeg);
      if (nextDeg === 0) {
        ready.push(child);
        ready.sort((a, b) => (orderIndex.get(a) ?? 0) - (orderIndex.get(b) ?? 0));
      }
    }
  }

  const cycleNodes: string[] = [];
  if (order.length < deduped.length) {
    for (const node of deduped) {
      if (!order.includes(node.id)) {
        cycleNodes.push(node.id);
        order.push(node.id);
      }
    }
    warnings.push(`Circular dependency detected involving: ${cycleNodes.join(", ")}.`);
  }

  // Compute wavefront layers (layer = 0 for roots/standalones, 1 + max(dep layer) for dependents).
  const layerOf = new Map<string, number>();
  for (const id of order) {
    if (cycleNodes.includes(id)) continue;
    const deps = validDeps.get(id) ?? [];
    if (deps.length === 0) {
      layerOf.set(id, 0);
    } else {
      let maxDep = 0;
      for (const dep of deps) {
        maxDep = Math.max(maxDep, layerOf.get(dep) ?? 0);
      }
      layerOf.set(id, maxDep + 1);
    }
  }
  const maxResolvedLayer = Array.from(layerOf.values()).reduce((acc, v) => Math.max(acc, v), 0);
  for (const id of cycleNodes) {
    layerOf.set(id, maxResolvedLayer + 1);
  }

  const layerBuckets = new Map<number, string[]>();
  for (const id of order) {
    const lyr = layerOf.get(id) ?? 0;
    const list = layerBuckets.get(lyr) ?? [];
    list.push(id);
    layerBuckets.set(lyr, list);
  }
  const layers = Array.from(layerBuckets.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([, ids]) => ids);

  const nodes: ParsedDagNode[] = order.map((id) => {
    const raw = byId.get(id)!;
    const deps = validDeps.get(id) ?? [];
    const children = childrenMap.get(id) ?? [];
    let kind: DagNodeKind = "standalone";
    if (deps.length > 0 || raw.depends_on.length > 0) {
      kind = "dependent";
    } else if (children.length > 0) {
      kind = "root";
    }
    return {
      id,
      kind,
      depends_on: deps,
      inputs: raw.inputs,
    };
  });

  const edges: EvalSweepDagEdge[] = [];
  for (const node of nodes) {
    for (const dep of node.depends_on) {
      edges.push({ from: dep, to: node.id });
    }
  }

  const mermaid =
    existingMermaid && warnings.length === 0
      ? existingMermaid
      : buildMermaidFlowchart(nodes, edges, nodeLabels);

  return { nodes, edges, order, layers, warnings, mermaid };
}

export function parseSweepDagYaml(yamlText: string): ParsedDagResult {
  const rawNodes: Array<{ id: string; depends_on: string[]; inputs: string[] }> = [];
  const lines = yamlText.split(/\r?\n/);

  let inQuestions = false;
  let questionsIndent = -1;
  let itemIndent = -1;
  let fieldIndent = -1;
  let blockScalarIndent = -1;
  let current: { id: string; depends_on: string[]; inputs: string[] } | null = null;
  let activeListField: "depends_on" | "inputs" | null = null;
  let activeListIndent = -1;

  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith("#")) continue;

    const indent = line.length - line.trimStart().length;

    if (blockScalarIndent >= 0) {
      if (indent > blockScalarIndent) continue;
      blockScalarIndent = -1;
    }

    if (!inQuestions) {
      if (/^questions:\s*(#.*)?$/.test(trimmed)) {
        inQuestions = true;
        questionsIndent = indent;
        itemIndent = -1;
        fieldIndent = -1;
        current = null;
        activeListField = null;
      }
      continue;
    }

    // Left the questions section when a sibling or outer key starts.
    if (indent <= questionsIndent && !trimmed.startsWith("-")) {
      inQuestions = false;
      current = null;
      fieldIndent = -1;
      activeListField = null;
      continue;
    }

    // Active multi-line block list for depends_on or inputs.
    if (activeListField && current) {
      const listItemMatch = trimmed.match(/^-\s+(.+)$/);
      if (listItemMatch && indent >= activeListIndent && (itemIndent < 0 || indent > itemIndent)) {
        const val = stripYamlScalar(listItemMatch[1]);
        if (val) {
          if (activeListField === "depends_on") {
            current.depends_on.push(val);
          } else {
            current.inputs.push(val);
          }
        }
        continue;
      }
      if (indent <= activeListIndent) {
        activeListField = null;
      }
    }

    // Start of a new question sequence item.
    if (trimmed.startsWith("-") && (itemIndent < 0 || indent <= itemIndent)) {
      itemIndent = indent;
      fieldIndent = -1;
      activeListField = null;
      current = { id: "", depends_on: [], inputs: [] };
      rawNodes.push(current);

      const rest = trimmed.slice(1).trim();
      const idInline = rest.match(/^id:\s*(.+)$/);
      if (idInline) {
        current.id = stripYamlScalar(idInline[1]);
      } else {
        const depInline = rest.match(/^depends_on:\s*\[([^\]]*)\]\s*(#.*)?$/);
        if (depInline) {
          current.depends_on.push(...parseInlineYamlList(depInline[1]));
        } else if (/^[a-zA-Z0-9_]+:\s*[|>][-+]?\s*(#.*)?$/.test(rest)) {
          blockScalarIndent = indent;
        }
      }
      continue;
    }

    if (!current) continue;

    if (fieldIndent < 0 && indent > itemIndent) {
      fieldIndent = indent;
    }
    // Skip deeply nested mappings (such as output_schema.properties.id) that are not top-level question fields.
    if (fieldIndent >= 0 && indent > fieldIndent) {
      if (/^[a-zA-Z0-9_]+:\s*[|>][-+]?\s*(#.*)?$/.test(trimmed)) {
        blockScalarIndent = indent;
      }
      continue;
    }

    if (/^[a-zA-Z0-9_]+:\s*[|>][-+]?\s*(#.*)?$/.test(trimmed)) {
      blockScalarIndent = indent;
      activeListField = null;
      continue;
    }

    const idMatch = trimmed.match(/^id:\s*(.+)$/);
    if (idMatch) {
      current.id = stripYamlScalar(idMatch[1]);
      activeListField = null;
      continue;
    }

    const depInlineList = trimmed.match(/^depends_on:\s*\[([^\]]*)\]\s*(#.*)?$/);
    if (depInlineList) {
      current.depends_on.push(...parseInlineYamlList(depInlineList[1]));
      activeListField = null;
      continue;
    }

    if (/^depends_on:\s*(#.*)?$/.test(trimmed)) {
      activeListField = "depends_on";
      activeListIndent = indent;
      continue;
    }

    const depScalar = trimmed.match(/^depends_on:\s*([^\[\s].*)$/);
    if (depScalar) {
      const val = stripYamlScalar(depScalar[1]);
      if (val && val !== "null" && val !== "~") {
        current.depends_on.push(val);
      }
      activeListField = null;
      continue;
    }

    const inputsInlineList = trimmed.match(/^inputs:\s*\[([^\]]*)\]\s*(#.*)?$/);
    if (inputsInlineList) {
      current.inputs.push(...parseInlineYamlList(inputsInlineList[1]));
      activeListField = null;
      continue;
    }

    if (/^inputs:\s*(#.*)?$/.test(trimmed)) {
      activeListField = "inputs";
      activeListIndent = indent;
      continue;
    }
  }

  return finalizeDagGraph(rawNodes.filter((n) => n.id.length > 0));
}

function buildGraphFromServerDag(dag: EvalSweepDag, nodeLabels?: Record<string, string>): ParsedDagResult {
  return finalizeDagGraph(
    dag.nodes.map((n) => ({
      id: n.id,
      depends_on: n.depends_on ?? [],
      inputs: n.inputs ?? [],
    })),
    dag.mermaid,
    nodeLabels,
  );
}

function buildGraphFromEdges(
  edges: ReadonlyArray<EvalSweepDagEdge>,
  nodeLabels?: Record<string, string>,
): ParsedDagResult {
  const depsByNode = new Map<string, string[]>();
  const order: string[] = [];
  const ensure = (id: string) => {
    if (!depsByNode.has(id)) {
      depsByNode.set(id, []);
      order.push(id);
    }
  };
  for (const edge of edges) {
    ensure(edge.from);
    ensure(edge.to);
    depsByNode.get(edge.to)!.push(edge.from);
  }
  const rawNodes = order.map((id) => ({
    id,
    depends_on: depsByNode.get(id) ?? [],
    inputs: [],
  }));
  return finalizeDagGraph(rawNodes, null, nodeLabels);
}

const NODE_COLORS: Record<
  DagNodeKind,
  { fill: string; stroke: string; text: string; badgeFill: string; badgeText: string; badgeLabel: string }
> = {
  root: {
    fill: "#052e16",
    stroke: "#22c55e",
    text: "#dcfce7",
    badgeFill: "#14532d",
    badgeText: "#86efac",
    badgeLabel: "root",
  },
  dependent: {
    fill: "#172554",
    stroke: "#3b82f6",
    text: "#dbeafe",
    badgeFill: "#1e3a8a",
    badgeText: "#93c5fd",
    badgeLabel: "step",
  },
  standalone: {
    fill: "#0f172a",
    stroke: "#64748b",
    text: "#e2e8f0",
    badgeFill: "#1e293b",
    badgeText: "#cbd5e1",
    badgeLabel: "solo",
  },
};

function truncateLabel(text: string, maxChars: number): string {
  const chars = Array.from(text);
  if (chars.length <= maxChars) return text;
  return `${chars.slice(0, maxChars - 1).join("")}…`;
}

export function WorkflowDagDiagram({
  serverDag,
  yamlText,
  fallbackEdges,
  nodeLabels,
  nodeRunCounts,
  title = "Workflow DAG",
  subtitle,
  emptyMessage = "No questions or DAG dependencies defined yet.",
  onSelectNode,
  compact = false,
}: WorkflowDagDiagramProps) {
  const [viewMode, setViewMode] = useState<"diagram" | "mermaid">("diagram");
  const [copyState, setCopyState] = useState<"idle" | "copied" | "error">("idle");
  const copyTimerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
      }
    };
  }, []);
  const rawMarkerId = useId();
  const markerId = `dag-arrow-${rawMarkerId.replace(/[^A-Za-z0-9_-]/g, "")}`;

  const graph = useMemo<ParsedDagResult>(() => {
    if (serverDag && serverDag.nodes.length > 0) {
      return buildGraphFromServerDag(serverDag, nodeLabels);
    }
    if (yamlText && yamlText.trim().length > 0) {
      const parsed = parseSweepDagYaml(yamlText);
      if (parsed.nodes.length > 0 || parsed.warnings.length > 0) {
        return parsed;
      }
    }
    if (fallbackEdges && fallbackEdges.length > 0) {
      return buildGraphFromEdges(fallbackEdges, nodeLabels);
    }
    return { nodes: [], edges: [], order: [], layers: [], warnings: [], mermaid: "" };
  }, [serverDag, yamlText, fallbackEdges, nodeLabels]);

  const layout = useMemo(() => {
    const nodeById = new Map(graph.nodes.map((n) => [n.id, n]));
    const showWavefronts = graph.layers.length > 1;
    const leftRail = showWavefronts ? 42 : 16;
    const padRight = 20;
    const padY = compact ? 18 : 22;
    const gapX = compact ? 22 : 28;
    const gapY = compact ? 52 : 62;
    const nodeH = compact ? 48 : 54;

    const widthForNode = (id: string): number => {
      const label = nodeLabels?.[id] ?? id;
      const estimated = Math.round(label.length * 7.4 + 44);
      return Math.max(144, Math.min(236, estimated));
    };

    const layerMetrics = graph.layers.map((ids) => {
      const widths = ids.map(widthForNode);
      const total = widths.reduce((sum, w) => sum + w, 0) + Math.max(0, ids.length - 1) * gapX;
      return { ids, widths, total };
    });

    const maxRowWidth = layerMetrics.reduce((acc, row) => Math.max(acc, row.total), 260);
    const svgWidth = Math.max(320, leftRail + maxRowWidth + padRight);
    const svgHeight =
      graph.layers.length === 0
        ? 120
        : padY * 2 + graph.layers.length * nodeH + Math.max(0, graph.layers.length - 1) * gapY;

    const boxes = new Map<
      string,
      {
        node: ParsedDagNode;
        x: number;
        y: number;
        w: number;
        h: number;
        cx: number;
        cy: number;
        layer: number;
      }
    >();

    const layerRows: Array<{ layer: number; y: number }> = [];

    layerMetrics.forEach((row, layerIdx) => {
      const y = padY + layerIdx * (nodeH + gapY);
      layerRows.push({ layer: layerIdx, y });
      let cursorX = leftRail + (maxRowWidth - row.total) / 2;
      row.ids.forEach((id, idx) => {
        const w = row.widths[idx];
        const node = nodeById.get(id)!;
        boxes.set(id, {
          node,
          x: cursorX,
          y,
          w,
          h: nodeH,
          cx: cursorX + w / 2,
          cy: y + nodeH / 2,
          layer: layerIdx,
        });
        cursorX += w + gapX;
      });
    });

    const paths = graph.edges
      .map((edge) => {
        const from = boxes.get(edge.from);
        const to = boxes.get(edge.to);
        if (!from || !to) return null;
        const x1 = from.cx;
        const y1 = from.y + from.h;
        const x2 = to.cx;
        const y2 = to.y - 2;
        const dy = Math.max(24, Math.abs(y2 - y1) * 0.5);
        const d = `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`;
        return { key: `${edge.from}->${edge.to}`, from: edge.from, to: edge.to, d };
      })
      .filter((item): item is { key: string; from: string; to: string; d: string } => item !== null);

    return { svgWidth, svgHeight, boxes, layerRows, paths, showWavefronts };
  }, [graph, nodeLabels, compact]);

  const handleCopyMermaid = async () => {
    if (!graph.mermaid) return;
    if (copyTimerRef.current !== null) {
      window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = null;
    }
    try {
      await navigator.clipboard.writeText(graph.mermaid);
      setCopyState("copied");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 1500);
    } catch {
      setCopyState("error");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 2500);
    }
  };

  return (
    <div className="space-y-3 rounded-xl border border-slate-800 bg-slate-900 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <div className="flex items-center gap-2">
            <h3 className="text-sm font-semibold text-white">{title}</h3>
            {graph.nodes.length > 0 && (
              <span className="rounded-full bg-slate-800 px-2 py-0.5 font-mono text-[10px] text-slate-300">
                {graph.nodes.length} node{graph.nodes.length === 1 ? "" : "s"} &middot; {graph.edges.length} edge
                {graph.edges.length === 1 ? "" : "s"}
              </span>
            )}
          </div>
          {subtitle && <p className="mt-0.5 text-xs text-slate-400">{subtitle}</p>}
        </div>

        {graph.nodes.length > 0 && (
          <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
            <div className="inline-flex rounded-lg border border-slate-700 bg-slate-950 p-0.5">
              <button
                type="button"
                onClick={() => setViewMode("diagram")}
                className={`rounded-md px-2 py-0.5 font-medium transition ${
                  viewMode === "diagram" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                }`}
              >
                Diagram
              </button>
              <button
                type="button"
                onClick={() => setViewMode("mermaid")}
                className={`rounded-md px-2 py-0.5 font-medium transition ${
                  viewMode === "mermaid" ? "bg-indigo-600 text-white" : "text-slate-400 hover:text-white"
                }`}
              >
                Mermaid
              </button>
            </div>
            <button
              type="button"
              onClick={() => void handleCopyMermaid()}
              className="rounded-lg border border-slate-700 bg-slate-950 px-2 py-1 text-slate-300 hover:border-indigo-500 hover:text-white"
            >
              {copyState === "copied" ? "Copied!" : copyState === "error" ? "Copy failed" : "Copy Mermaid"}
            </button>
          </div>
        )}
      </div>

      {graph.warnings.length > 0 && (
        <div className="rounded-lg border border-amber-500/40 bg-amber-950/30 px-3 py-2 text-xs text-amber-200">
          <ul className="list-disc space-y-0.5 pl-4">
            {graph.warnings.map((w, idx) => (
              <li key={idx}>{w}</li>
            ))}
          </ul>
        </div>
      )}

      {graph.nodes.length === 0 ? (
        <p className="text-xs text-slate-500">{emptyMessage}</p>
      ) : viewMode === "mermaid" ? (
        <pre className="max-h-72 overflow-auto rounded-lg border border-slate-800 bg-slate-950 p-3 font-mono text-xs text-emerald-200">
          {graph.mermaid}
        </pre>
      ) : (
        <div className="space-y-2">
          <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950/90">
            <svg
              role="img"
              aria-label={title}
              width={layout.svgWidth}
              height={layout.svgHeight}
              viewBox={`0 0 ${layout.svgWidth} ${layout.svgHeight}`}
              className="mx-auto block"
            >
              <defs>
                <marker
                  id={markerId}
                  viewBox="0 0 10 10"
                  refX="8"
                  refY="5"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M 0 1 L 10 5 L 0 9 z" fill="#60a5fa" />
                </marker>
              </defs>

              {/* Subtle wavefront labels on left rail when multi-layer */}
              {layout.showWavefronts &&
                layout.layerRows.map((row) => (
                  <g key={`wave-${row.layer}`}>
                    <text
                      x={12}
                      y={row.y + (compact ? 28 : 31)}
                      fill="#64748b"
                      fontSize="10"
                      fontFamily="ui-monospace, SFMono-Regular, Menlo, monospace"
                    >
                      W{row.layer + 1}
                    </text>
                  </g>
                ))}

              {/* Directed dependency edges */}
              {layout.paths.map((edge) => (
                <path
                  key={edge.key}
                  d={edge.d}
                  fill="none"
                  stroke="#60a5fa"
                  strokeOpacity={0.78}
                  strokeWidth={1.75}
                  markerEnd={`url(#${markerId})`}
                />
              ))}

              {/* DAG nodes */}
              {Array.from(layout.boxes.values()).map((box) => {
                const palette = NODE_COLORS[box.node.kind];
                const fullLabel = nodeLabels?.[box.node.id] ?? box.node.id;
                const shortLabel = truncateLabel(fullLabel, 24);
                const runCount = nodeRunCounts?.[box.node.id];
                const inputCount = box.node.inputs.length;
                const subParts: string[] = [palette.badgeLabel];
                if (typeof runCount === "number" && runCount > 0) {
                  subParts.push(`${runCount} run${runCount === 1 ? "" : "s"}`);
                }
                if (inputCount > 0) {
                  subParts.push(`${inputCount} input${inputCount === 1 ? "" : "s"}`);
                }
                const clickable = Boolean(onSelectNode);

                return (
                  <g
                    key={box.node.id}
                    transform={`translate(${box.x}, ${box.y})`}
                    className={clickable ? "cursor-pointer" : undefined}
                    role={clickable ? "button" : undefined}
                    tabIndex={clickable ? 0 : undefined}
                    onClick={clickable ? () => onSelectNode?.(box.node.id) : undefined}
                    onKeyDown={
                      clickable
                        ? (e) => {
                            if (e.key === "Enter" || e.key === " ") {
                              e.preventDefault();
                              onSelectNode?.(box.node.id);
                            }
                          }
                        : undefined
                    }
                  >
                    <title>
                      {fullLabel} ({box.node.kind}
                      {box.node.depends_on.length > 0 ? `; depends on: ${box.node.depends_on.join(", ")}` : ""})
                    </title>
                    <rect
                      x={0}
                      y={0}
                      width={box.w}
                      height={box.h}
                      rx={10}
                      ry={10}
                      fill={palette.fill}
                      stroke={palette.stroke}
                      strokeWidth={1.6}
                    />
                    <text
                      x={box.w / 2}
                      y={compact ? 21 : 23}
                      textAnchor="middle"
                      fill={palette.text}
                      fontSize="12"
                      fontWeight={600}
                      fontFamily="ui-monospace, SFMono-Regular, Menlo, monospace"
                    >
                      {shortLabel}
                    </text>
                    <text
                      x={box.w / 2}
                      y={compact ? 38 : 42}
                      textAnchor="middle"
                      fill={palette.badgeText}
                      fontSize="10"
                      fontFamily="ui-sans-serif, system-ui, sans-serif"
                    >
                      {subParts.join(" · ")}
                    </text>
                  </g>
                );
              })}
            </svg>
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-400">
            <div className="flex flex-wrap items-center gap-3">
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm border border-green-500 bg-green-950" />
                Root
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm border border-blue-500 bg-blue-950" />
                Dependent
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm border border-slate-500 bg-slate-900" />
                Standalone
              </span>
            </div>
            {onSelectNode && <span className="text-slate-500">Click any node to inspect matching runs</span>}
          </div>
        </div>
      )}
    </div>
  );
}
