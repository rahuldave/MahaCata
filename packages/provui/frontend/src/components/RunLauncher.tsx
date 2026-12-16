import { useState } from "react";
import { ApiError, createRun } from "../api";
import type { CreateRunResponse } from "../types";
import { LiveFeedPanel } from "./LiveFeedPanel";

export interface RunLauncherInitial {
  org?: string;
  domain?: string;
  env?: string;
  bundleScheme?: string;
  project?: string;
  app?: string;
  experiment?: string;
  parentRun?: string;
  agentName?: string;
  backend?: string;
  model?: string;
  prompt?: string;
  instructions?: string;
  inputs?: string[];
  tools?: string[];
  mcpServers?: string[];
  provcatRoPrefixes?: string[];
  stream?: boolean;
  sessionId?: string;
  profilePin?: string;
  surface?: string;
  externalFacing?: boolean;
  runtime?: string;
  evidenceMode?: string;
  yaml?: string;
}

interface RunLauncherProps {
  initial?: RunLauncherInitial;
  defaultOrg: string;
  defaultActor: string;
  onNavigate: (path: string) => void;
  onAuthExpired: () => void;
  onClose?: () => void;
  onJobStarted?: (jobId: string) => void;
}

export function RunLauncher({
  initial,
  defaultOrg,
  defaultActor,
  onNavigate,
  onAuthExpired,
  onClose,
  onJobStarted,
}: RunLauncherProps) {
  const [mode, setMode] = useState<"guided" | "yaml">(initial?.yaml ? "yaml" : "guided");
  const [org, setOrg] = useState(initial?.org ?? defaultOrg);
  const [domain, setDomain] = useState(initial?.domain || "default");
  const [env, setEnv] = useState(initial?.env ?? "dev");
  const [projectUri, setProjectUri] = useState(initial?.project ?? "");
  const [appUri, setAppUri] = useState(initial?.app ?? "");
  const [expUri, setExpUri] = useState(initial?.experiment ?? "");
  const [parentRun, setParentRun] = useState(initial?.parentRun ?? "");
  const [agentName, setAgentName] = useState(initial?.agentName ?? "");
  const [backend, setBackend] = useState(initial?.backend ?? "litellm");
  const [model, setModel] = useState(initial?.model ?? "gpt-4o-mini");
  const [instructions, setInstructions] = useState(initial?.instructions ?? "");
  const [prompt, setPrompt] = useState(initial?.prompt ?? "");
  const [inputsText, setInputsText] = useState((initial?.inputs ?? []).join("\n"));
  const [toolsText, setToolsText] = useState((initial?.tools ?? []).join(", "));
  const [mcpServersText, setMcpServersText] = useState((initial?.mcpServers ?? []).join(", "));
  const [roPrefixesText, setRoPrefixesText] = useState((initial?.provcatRoPrefixes ?? []).join(", "));
  const [streamReply, setStreamReply] = useState(initial?.stream ?? true);
  const [bundleScheme, setBundleScheme] = useState(initial?.bundleScheme ?? "");
  const [sessionId, setSessionId] = useState(initial?.sessionId ?? "");
  const [profilePin, setProfilePin] = useState(initial?.profilePin ?? "");
  const [surface, setSurface] = useState(initial?.surface ?? "");
  const [externalFacing, setExternalFacing] = useState(initial?.externalFacing ?? false);
  const [runtime, setRuntime] = useState(initial?.runtime ?? "");
  const [evidenceMode, setEvidenceMode] = useState(initial?.evidenceMode ?? "");
  const [liveLevel, setLiveLevel] = useState<"names" | "usage" | "bodies">("bodies");
  const [mockResponse, setMockResponse] = useState("");
  const [yamlText, setYamlText] = useState(
    initial?.yaml ||
      `run:\n  org: ${initial?.org ?? defaultOrg}\n  domain: ${initial?.domain || "default"}\n  env: ${initial?.env ?? "dev"}\n  actor: ${defaultActor}\nagent:\n  name: ${initial?.agentName || "assistant"}\n  backend: ${initial?.backend ?? "litellm"}\n  model: ${initial?.model ?? "gpt-4o-mini"}\n  prompt: "${initial?.prompt ?? ""}"\n  stream: true\n`,
  );

  const [preflight, setPreflight] = useState<CreateRunResponse | null>(null);
  const [activeJobId, setActiveJobId] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const parsedTools = toolsText
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const parsedMcpServers = mcpServersText
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const parsedRoPrefixes = roPrefixesText
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const canUseMock =
    mode === "yaml" ||
    (backend.trim() === "litellm" &&
      parsedTools.length === 0 &&
      parsedMcpServers.length === 0 &&
      parsedRoPrefixes.length === 0);

  function buildPayload(dryRun: boolean) {
    const cleanMock = canUseMock && mockResponse.trim() ? mockResponse.trim() : null;
    const sharedOptions = {
      parent_run: parentRun.trim() || null,
      session_id: sessionId.trim() || null,
      profile_pin: profilePin.trim() || null,
      surface: surface.trim() || null,
      external_facing: externalFacing,
      runtime: runtime.trim() || null,
      mode: evidenceMode.trim() || null,
      dry_run: dryRun,
      mock_response: cleanMock,
      live_level: liveLevel,
    };
    if (mode === "yaml") {
      return {
        yaml: yamlText,
        ...sharedOptions,
      };
    }
    const inputs = inputsText
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);
    return {
      run: {
        org: org.trim(),
        domain: domain.trim() || "default",
        env: env.trim(),
        actor: defaultActor,
        ...(bundleScheme.trim() ? { bundle_scheme: bundleScheme.trim() } : {}),
      },
      agent: {
        name: agentName.trim(),
        backend: backend.trim(),
        model: model.trim(),
        instructions: instructions.trim(),
        prompt: prompt.trim(),
        inputs,
        tools: parsedTools,
        ...(parsedMcpServers.length > 0 ? { mcp_servers: parsedMcpServers } : {}),
        ...(parsedRoPrefixes.length > 0 ? { provcat_ro_prefixes: parsedRoPrefixes } : {}),
        stream: streamReply,
      },
      project: projectUri.trim() || null,
      app: appUri.trim() || null,
      experiment: expUri.trim() || null,
      ...sharedOptions,
    };
  }

  async function submitRun(dryRun: boolean) {
    setSubmitting(true);
    setError(null);
    if (!dryRun) setPreflight(null);
    try {
      const res = await createRun(buildPayload(dryRun));
      if (dryRun) {
        setPreflight(res);
      } else if (res.execution_id) {
        setActiveJobId(res.execution_id);
        onJobStarted?.(res.execution_id);
      }
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onAuthExpired();
        return;
      }
      setError(err instanceof Error ? err.message : "Run launch failed.");
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="space-y-4 rounded-xl border border-indigo-800/70 bg-slate-900 p-5 text-xs">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-3">
        <div>
          <h2 className="text-sm font-semibold text-white">Launch Out-of-Process Run</h2>
          <p className="text-[11px] text-slate-400">
            Executes in an isolated worker subprocess with live SSE streaming and SQLite evidence recording.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button
            type="button"
            onClick={() => setMode("guided")}
            className={`rounded-lg px-3 py-1 font-medium ${
              mode === "guided" ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
            }`}
          >
            Guided Form
          </button>
          <button
            type="button"
            onClick={() => setMode("yaml")}
            className={`rounded-lg px-3 py-1 font-medium ${
              mode === "yaml" ? "bg-indigo-600 text-white" : "border border-slate-700 text-slate-300"
            }`}
          >
            YAML Editor
          </button>
          {onClose && (
            <button type="button" onClick={onClose} className="text-slate-400 hover:text-white">
              Close
            </button>
          )}
        </div>
      </div>

      {error && (
        <div role="alert" className="rounded-lg border border-rose-800 bg-rose-950/60 px-3 py-2 text-rose-200">
          {error}
        </div>
      )}

      {mode === "guided" ? (
        <div className="space-y-3">
          <div className="grid gap-2 md:grid-cols-3">
            <input
              value={org}
              onChange={(e) => setOrg(e.target.value)}
              placeholder={`org (e.g. ${defaultOrg})`}
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={domain}
              onChange={(e) => setDomain(e.target.value)}
              placeholder="domain (e.g. default)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={env}
              onChange={(e) => setEnv(e.target.value)}
              placeholder="env (e.g. dev)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
          </div>
          <div className="grid gap-2 md:grid-cols-3">
            <input
              value={projectUri}
              onChange={(e) => setProjectUri(e.target.value)}
              placeholder="Optional project://org/domain/env/project"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={appUri}
              onChange={(e) => setAppUri(e.target.value)}
              placeholder="Optional app://org/domain/env/project/app"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={expUri}
              onChange={(e) => setExpUri(e.target.value)}
              placeholder="Optional experiment:// URI"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
          </div>
          <div className="grid gap-2 md:grid-cols-3">
            <input
              value={agentName}
              onChange={(e) => setAgentName(e.target.value)}
              placeholder="Agent name"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <select
              aria-label="Agent backend"
              value={backend}
              onChange={(e) => setBackend(e.target.value)}
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
            >
              <option value="litellm">litellm</option>
              <option value="pydantic-ai">pydantic-ai</option>
              <option value="workflow">workflow</option>
            </select>
            <input
              value={model}
              onChange={(e) => setModel(e.target.value)}
              placeholder="Model (e.g. gpt-4o-mini)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
          </div>
          <input
            value={instructions}
            onChange={(e) => setInstructions(e.target.value)}
            placeholder="System instructions"
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
          />
          <textarea
            rows={2}
            value={prompt}
            onChange={(e) => setPrompt(e.target.value)}
            placeholder="Prompt"
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
          />
          <textarea
            rows={2}
            value={inputsText}
            onChange={(e) => setInputsText(e.target.value)}
            placeholder="Input catalog URIs (one per line, logical or pinned)"
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
          />
          <div className="grid gap-2 md:grid-cols-3">
            <input
              value={toolsText}
              onChange={(e) => setToolsText(e.target.value)}
              placeholder="Tools (comma-separated)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={bundleScheme}
              onChange={(e) => setBundleScheme(e.target.value)}
              placeholder="Bundle scheme (e.g. run)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={parentRun}
              onChange={(e) => setParentRun(e.target.value)}
              placeholder="Optional parent_run ID"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
          </div>
          <div className="grid gap-2 md:grid-cols-2">
            <input
              value={mcpServersText}
              onChange={(e) => setMcpServersText(e.target.value)}
              placeholder="Optional MCP servers (comma-separated mcp:// URIs)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
            <input
              value={roPrefixesText}
              onChange={(e) => setRoPrefixesText(e.target.value)}
              placeholder="Optional provcat RO prefixes (comma-separated)"
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
            />
          </div>
          <label className="flex items-center gap-2 text-slate-300">
            <input type="checkbox" checked={streamReply} onChange={(e) => setStreamReply(e.target.checked)} />
            Stream model reply deltas (`stream: true`)
          </label>
        </div>
      ) : (
        <div className="space-y-2">
          <textarea
            rows={12}
            value={yamlText}
            onChange={(e) => setYamlText(e.target.value)}
            className="w-full rounded-lg border border-slate-700 bg-slate-950 p-3 font-mono text-xs text-slate-200"
          />
          <input
            value={parentRun}
            onChange={(e) => setParentRun(e.target.value)}
            placeholder="Optional parent_run ID"
            className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
          />
        </div>
      )}

      <div className="grid gap-2 md:grid-cols-4">
        <select
          aria-label="Execution runtime"
          value={runtime}
          onChange={(e) => setRuntime(e.target.value)}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        >
          <option value="">Runtime: default</option>
          <option value="none">Runtime: none</option>
          <option value="bwrap">Runtime: bwrap</option>
          <option value="sandbox_exec">Runtime: sandbox_exec</option>
          <option value="single_container">Runtime: single_container</option>
        </select>
        <select
          aria-label="Evidence mode"
          value={evidenceMode}
          onChange={(e) => setEvidenceMode(e.target.value)}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        >
          <option value="">Mode: default</option>
          <option value="lenient">Mode: lenient</option>
          <option value="strict">Mode: strict</option>
        </select>
        <input
          value={surface}
          onChange={(e) => setSurface(e.target.value)}
          placeholder="Optional surface (e.g. react_app, cli)"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
        <input
          value={sessionId}
          onChange={(e) => setSessionId(e.target.value)}
          placeholder="Optional session_id"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
      </div>

      <div className="grid gap-2 md:grid-cols-2">
        <input
          value={profilePin}
          onChange={(e) => setProfilePin(e.target.value)}
          placeholder="Optional profile_pin (profile://...?at=...)"
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-white"
        />
        <label className="flex items-center gap-2 rounded-lg border border-slate-800 bg-slate-950/60 px-3 py-2 text-slate-300">
          <input
            type="checkbox"
            checked={externalFacing}
            onChange={(e) => setExternalFacing(e.target.checked)}
          />
          External-facing surface (`external_facing: true`)
        </label>
      </div>

      <div className="grid gap-2 md:grid-cols-2">
        <input
          value={canUseMock ? mockResponse : ""}
          disabled={!canUseMock}
          onChange={(e) => setMockResponse(e.target.value)}
          placeholder={
            canUseMock
              ? "Offline mock response (leave blank to call live LLM backend)"
              : "Offline mock response (litellm with no tools only)"
          }
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white disabled:opacity-50"
        />
        <select
          aria-label="Live telemetry level"
          value={liveLevel}
          onChange={(e) => setLiveLevel(e.target.value as "names" | "usage" | "bodies")}
          className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-white"
        >
          <option value="bodies">Live feed level: bodies</option>
          <option value="usage">Live feed level: usage</option>
          <option value="names">Live feed level: names</option>
        </select>
      </div>

      <div className="flex flex-wrap gap-2">
        <button
          type="button"
          disabled={submitting}
          onClick={() => void submitRun(true)}
          className="rounded-lg border border-slate-600 px-4 py-2 font-medium text-slate-200 hover:border-indigo-400 disabled:opacity-50"
        >
          Pre-flight Check
        </button>
        <button
          type="button"
          disabled={submitting}
          onClick={() => void submitRun(false)}
          className="rounded-lg bg-indigo-600 px-4 py-2 font-medium text-white hover:bg-indigo-500 disabled:opacity-50"
        >
          {submitting ? "Submitting..." : "Start Run"}
        </button>
      </div>

      {preflight && (
        <div className="rounded-lg border border-emerald-800/70 bg-emerald-950/30 p-3 font-mono text-[11px] text-emerald-200">
          <p className="font-semibold">Pre-flight passed (policy SHA-256: {preflight.telemetry_policy_sha256?.slice(0, 16)})</p>
          <p className="mt-1">Live level: {preflight.live_level}</p>
          {preflight.grants && preflight.grants.length > 0 && (
            <ul className="mt-1 list-inside list-disc">
              {preflight.grants.map((g) => (
                <li key={g.resource}>
                  {g.decision}: {g.resource} ({g.policy})
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      {activeJobId && (
        <LiveFeedPanel
          title={`Live Execution ${activeJobId}`}
          streamUrl={`/api/v1/executions/${encodeURIComponent(activeJobId)}/events?level=${encodeURIComponent(liveLevel)}`}
          jobId={activeJobId}
          onNavigate={onNavigate}
          onAuthExpired={onAuthExpired}
        />
      )}
    </div>
  );
}
