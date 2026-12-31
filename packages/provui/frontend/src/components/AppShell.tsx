import { useCallback, useEffect, useRef, useState } from "react";
import {
  ApiError,
  fetchDashboard,
  fetchExperiments,
  fetchProjectApps,
  fetchProjects,
  fetchRuns,
  fetchSystemHealth,
  fetchWaits,
  streamWaitEvents,
} from "../api";
import {
  PLATFORM_SECTIONS,
  REGISTRY_SECTIONS,
  ROLES,
  SECTIONS,
  type DashboardSummary,
  type ExperimentsListResponse,
  type ProjectAppsListResponse,
  type ProjectsListResponse,
  type Role,
  type RunsListResponse,
  type SessionResponse,
  type SystemHealth,
} from "../types";
import { buildBreadcrumbs, type RouteState } from "../urlState";
import { waitEventsBus } from "../waitEventsBus";
import { AgentsView } from "./AgentsView";
import { AppsView } from "./AppsView";
import { Breadcrumbs } from "./Breadcrumbs";
import { DataView } from "./DataView";
import { EvalWorkbenchView } from "./EvalWorkbenchView";
import { ExperimentsView } from "./ExperimentsView";
import { HelpTip } from "./HelpTip";
import { ImagesView } from "./ImagesView";
import { ModelsView } from "./ModelsView";
import { ProfilesView } from "./ProfilesView";
import { ProjectsView } from "./ProjectsView";
import { RunsView } from "./RunsView";
import { SystemsView } from "./SystemsView";
import { WaitsView } from "./WaitsView";

interface AppShellProps {
  session: SessionResponse;
  route: RouteState;
  onNavigate: (path: string, opts?: { replace?: boolean }) => void;
  onRoleChange: (role: Role) => void;
  onSearchChange: (q: string) => void;
  onLogout: () => Promise<void>;
  onAuthExpired: () => void;
}

export function AppShell({
  session,
  route,
  onNavigate,
  onRoleChange,
  onSearchChange,
  onLogout,
  onAuthExpired,
}: AppShellProps) {
  const [health, setHealth] = useState<SystemHealth | null>(null);
  const [dashboard, setDashboard] = useState<DashboardSummary | null>(null);
  const [projectsSummary, setProjectsSummary] = useState<ProjectsListResponse | null>(null);
  const [appsSummary, setAppsSummary] = useState<ProjectAppsListResponse | null>(null);
  const [expsSummary, setExpsSummary] = useState<ExperimentsListResponse | null>(null);
  const [runsSummary, setRunsSummary] = useState<RunsListResponse | null>(null);
  const [activeWaitsCount, setActiveWaitsCount] = useState<number>(0);
  const [error, setError] = useState<string | null>(null);
  const waitBadgeSeqRef = useRef<number>(0);
  const countReqSeqRef = useRef<number>(0);

  const refreshActiveWaitsCount = useCallback(() => {
    const reqSeq = ++countReqSeqRef.current;
    fetchWaits({ status: "active", limit: 100 })
      .then((res) => {
        if (countReqSeqRef.current === reqSeq) setActiveWaitsCount(res.waits.length);
      })
      .catch(() => {
        // Executions/waits store may be unconfigured or restricted.
      });
  }, []);

  useEffect(() => {
    let active = true;
    let retryTimer: number | null = null;
    let countDebounceTimer: number | null = null;
    let controller = new AbortController();
    refreshActiveWaitsCount();

    const scheduleCountRefresh = () => {
      if (!active) return;
      if (countDebounceTimer !== null) window.clearTimeout(countDebounceTimer);
      countDebounceTimer = window.setTimeout(() => {
        countDebounceTimer = null;
        if (active) refreshActiveWaitsCount();
      }, 150);
    };

    const connect = () => {
      if (!active) return;
      controller = new AbortController();
      waitEventsBus.setConnected(true);
      void streamWaitEvents(
        {
          onEvent: (ev) => {
            if (!active) return;
            if (typeof ev.seq === "number" && ev.seq > waitBadgeSeqRef.current) {
              waitBadgeSeqRef.current = ev.seq;
            }
            waitEventsBus.publish(ev);
            if (
              ev.event_type === "wait_opened" ||
              ev.event_type === "wait_resolved" ||
              ev.event_type === "wait_expired" ||
              ev.event_type === "resync"
            ) {
              scheduleCountRefresh();
            }
          },
          onDone: () => {
            if (!active) return;
            waitEventsBus.setConnected(false);
            retryTimer = window.setTimeout(connect, 3000);
          },
          onError: (err) => {
            if (!active) return;
            waitEventsBus.setConnected(false);
            if (err instanceof ApiError && err.status === 401) {
              onAuthExpired();
              return;
            }
            if (err instanceof ApiError && (err.status === 403 || err.status === 404 || err.status === 503)) {
              return;
            }
            retryTimer = window.setTimeout(connect, 5000);
          },
        },
        {
          lastEventId: waitBadgeSeqRef.current > 0 ? waitBadgeSeqRef.current : undefined,
          signal: controller.signal,
        },
      );
    };

    connect();
    return () => {
      active = false;
      waitEventsBus.setConnected(false);
      controller.abort();
      if (retryTimer !== null) window.clearTimeout(retryTimer);
      if (countDebounceTimer !== null) window.clearTimeout(countDebounceTimer);
    };
  }, [refreshActiveWaitsCount, onAuthExpired]);

  useEffect(() => {
    let active = true;
    setError(null);
    Promise.all([
      fetchSystemHealth(),
      fetchDashboard(route.role),
      fetchProjects(),
      fetchProjectApps().catch(() => ({ configured: false, apps: [], grant_id: "" })),
      fetchExperiments(),
      fetchRuns({ limit: 5, include_internal: false }),
    ])
      .then(([h, d, p, a, e, r]) => {
        if (!active) return;
        setHealth(h);
        setDashboard(d);
        setProjectsSummary(p);
        setAppsSummary(a);
        setExpsSummary(e);
        setRunsSummary(r);
      })
      .catch((err: unknown) => {
        if (!active) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setError(err instanceof Error ? err.message : "Failed to load workspace status.");
      });
    return () => {
      active = false;
    };
  }, [route.role, onAuthExpired]);

  const crumbs = buildBreadcrumbs(route);

  return (
    <div className="flex min-h-screen flex-col bg-slate-950 text-slate-100">
      <header className="sticky top-0 z-10 flex flex-wrap items-center justify-between gap-4 border-b border-slate-800 bg-slate-900/95 px-6 py-3 backdrop-blur">
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={() => onNavigate("/")}
            className="text-base font-semibold tracking-tight text-white hover:text-indigo-300"
          >
            MahaCata
          </button>
          <span className="rounded-md border border-slate-700 bg-slate-800 px-2 py-0.5 text-xs font-medium text-slate-300">
            org: {session.principal.org}
          </span>
          <span className="rounded-md border border-indigo-800 bg-indigo-950/70 px-2 py-0.5 text-xs font-medium text-indigo-300">
            broker: {health?.broker ?? "allow_all"}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <input
            type="search"
            value={route.q}
            onChange={(e) => onSearchChange(e.target.value)}
            placeholder="Filter projects, experiments, catalog URIs or runs..."
            className="w-60 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none"
          />

          <label className="flex items-center gap-2 text-xs font-medium text-slate-400">
            <span>View</span>
            <select
              aria-label="Stakeholder View"
              value={route.role}
              onChange={(e) => onRoleChange(e.target.value as Role)}
              className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-sm text-white focus:border-indigo-500 focus:outline-none"
            >
              {ROLES.map((role) => (
                <option key={role} value={role}>
                  {role}
                </option>
              ))}
            </select>
          </label>

          <div className="flex items-center gap-2 border-l border-slate-800 pl-3 text-sm">
            <span className="text-slate-300">{session.principal.display_name}</span>
            <button
              type="button"
              onClick={() => void onLogout()}
              className="rounded-lg border border-slate-700 px-2.5 py-1 text-xs font-medium text-slate-300 transition hover:border-slate-500 hover:text-white"
            >
              Sign out
            </button>
          </div>
        </div>
      </header>

      <div className="flex flex-1">
        <nav aria-label="Primary navigation" className="w-56 shrink-0 border-r border-slate-800 bg-slate-900/50 p-4">
          <p className="px-3 text-[11px] font-semibold uppercase tracking-wider text-slate-500">Workspace</p>
          <ul className="mt-2 space-y-1">
            {SECTIONS.map((item) => {
              const active = route.section === item.id;
              return (
                <li key={item.id}>
                  <button
                    type="button"
                    onClick={() => onNavigate(item.path)}
                    className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-left text-sm transition ${
                      active
                        ? "bg-indigo-600/20 font-semibold text-indigo-300 ring-1 ring-indigo-500/40"
                        : "text-slate-300 hover:bg-slate-800/70 hover:text-white"
                    }`}
                  >
                    <span>{item.label}</span>
                    {item.id === "waits" && activeWaitsCount > 0 && (
                      <span
                        aria-label={`${activeWaitsCount} active waits`}
                        className="rounded-full bg-amber-500/20 px-2 py-0.5 font-mono text-[11px] font-semibold text-amber-300 ring-1 ring-amber-500/40"
                      >
                        {activeWaitsCount}
                      </span>
                    )}
                  </button>
                </li>
              );
            })}
          </ul>

          <div className="mt-6 border-t border-slate-800 pt-4">
            <p className="px-3 text-[11px] font-semibold uppercase tracking-wider text-slate-500">
              Catalog &amp; Registries
            </p>
            <ul className="mt-2 space-y-1">
              {REGISTRY_SECTIONS.map((item) => {
                const active = route.section === item.id;
                return (
                  <li key={item.id}>
                    <button
                      type="button"
                      onClick={() => onNavigate(item.path)}
                      className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-left text-sm transition ${
                        active
                          ? "bg-indigo-600/20 font-semibold text-indigo-300 ring-1 ring-indigo-500/40"
                          : "text-slate-300 hover:bg-slate-800/70 hover:text-white"
                      }`}
                    >
                      <span>{item.label}</span>
                    {item.id === "waits" && activeWaitsCount > 0 && (
                      <span
                        aria-label={`${activeWaitsCount} active waits`}
                        className="rounded-full bg-amber-500/20 px-2 py-0.5 font-mono text-[11px] font-semibold text-amber-300 ring-1 ring-amber-500/40"
                      >
                        {activeWaitsCount}
                      </span>
                    )}
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>

          <div className="mt-6 border-t border-slate-800 pt-4">
            <p className="px-3 text-[11px] font-semibold uppercase tracking-wider text-slate-500">Platform</p>
            <ul className="mt-2 space-y-1">
              {PLATFORM_SECTIONS.map((item) => {
                const active = route.section === item.id;
                return (
                  <li key={item.id}>
                    <button
                      type="button"
                      onClick={() => onNavigate(item.path)}
                      className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-left text-sm transition ${
                        active
                          ? "bg-indigo-600/20 font-semibold text-indigo-300 ring-1 ring-indigo-500/40"
                          : "text-slate-300 hover:bg-slate-800/70 hover:text-white"
                      }`}
                    >
                      <span>{item.label}</span>
                    {item.id === "waits" && activeWaitsCount > 0 && (
                      <span
                        aria-label={`${activeWaitsCount} active waits`}
                        className="rounded-full bg-amber-500/20 px-2 py-0.5 font-mono text-[11px] font-semibold text-amber-300 ring-1 ring-amber-500/40"
                      >
                        {activeWaitsCount}
                      </span>
                    )}
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>

          {/* Dynamic experiment type shortcuts populated straight from the evidence DB (e.g. tutorial, tour) */}
          {(expsSummary?.types.length ?? 0) > 0 && (
            <div className="mt-6 border-t border-slate-800 pt-4">
              <p className="px-3 text-[11px] font-semibold uppercase tracking-wider text-slate-500">
                Experiment Types
              </p>
              <ul className="mt-2 space-y-1">
                {(expsSummary?.types ?? []).map((t) => (
                  <li key={t}>
                    <button
                      type="button"
                      onClick={() => onNavigate(`/experiments?type=${encodeURIComponent(t)}`)}
                      className={`block w-full truncate rounded-lg px-3 py-1.5 text-left font-mono text-xs transition ${
                        route.section === "experiments" && route.expTypeFilter === t
                          ? "bg-indigo-600/20 text-indigo-300"
                          : "text-slate-400 hover:bg-slate-800/70 hover:text-white"
                      }`}
                    >
                      {t}
                    </button>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </nav>

        <main className="min-w-0 flex-1 p-8">
          <Breadcrumbs items={crumbs} onNavigate={(path) => onNavigate(path)} />

          {error && (
            <div role="alert" className="mb-6 rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
              {error}
            </div>
          )}

          {route.section === "dashboard" && (
            <section className="space-y-6">
              <div>
                <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">
                  Stakeholder view: {dashboard?.title ?? route.role}
                </p>
                <h1 className="mt-1 text-2xl font-semibold text-white">Welcome, {session.principal.display_name}</h1>
                <p className="mt-2 max-w-2xl text-sm text-slate-400">{dashboard?.focus}</p>
              </div>

              <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/waits")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/waits")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-amber-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Approvals &amp; Forms
                    <HelpTip
                      title="HITL Approvals & Forms"
                      body="Pending human-in-the-loop approvals, clarifications, and structured forms paused across agent and workflow executions."
                      docPath="provui.html"
                    />
                  </p>
                  <p className="mt-2 text-2xl font-semibold text-amber-300">{activeWaitsCount}</p>
                  <p className="mt-1 text-xs text-amber-400">Review active waits &amp; forms &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/projects")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/projects")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Projects
                    <HelpTip
                      title="Projects"
                      body="Top-level workspace unit owning experiments, user-facing apps, prompts, skills, and reference answers."
                      uri="project://org/domain/env/project"
                      docPath="nouns-and-uris.html"
                    />
                  </p>
                  <p className="mt-2 text-2xl font-semibold text-white">{projectsSummary?.projects.length ?? 0}</p>
                  <p className="mt-1 text-xs text-indigo-400">Inspect baselines, canaries &amp; apps &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/apps")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/apps")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Apps
                    <HelpTip
                      title="Apps (Access Surfaces)"
                      body="User-facing web, CLI, API, or MCP surfaces bound to one Project, a pinned Profile, and project experiments."
                      uri="app://org/domain/env/project/app_name"
                      docPath="nouns-and-uris.html"
                    />
                  </p>
                  <p className="mt-2 text-2xl font-semibold text-white">{appsSummary?.apps.length ?? 0}</p>
                  <p className="mt-1 text-xs text-indigo-400">Manage surfaces, profiles &amp; experiments &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/experiments")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/experiments")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Experiments
                    <HelpTip
                      title="Experiments"
                      body="Versioned folders inside a Project holding experiment.yaml and sweep.yaml. Every run belongs to an experiment."
                      uri="experiment://org/domain/env/project/exp_name"
                      docPath="nouns-and-uris.html"
                    />
                  </p>
                  <p className="mt-2 text-2xl font-semibold text-white">{expsSummary?.experiments.length ?? 0}</p>
                  <p className="mt-1 text-xs text-indigo-400">Version diff, compare &amp; launch &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/evaluations")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/evaluations")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Eval Workbench
                    <HelpTip
                      title="Evaluation Workbench"
                      body="Run DAG sweeps, inspect judge traces and Cohen's kappa agreement, vote in the blind Pairwise Arena, and edit prompts, skills, and reference answers."
                      docPath="provui.html"
                    />
                  </p>
                  <p className="mt-2 text-sm font-semibold text-indigo-300">Leaderboard, Sweeps, Judges &amp; Arena</p>
                  <p className="mt-1 text-xs text-indigo-400">Scores, cost, &kappa; &amp; Elo &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/audit")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/audit")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Agent Runs
                    <HelpTip
                      title="Agent Runs & Evidence"
                      body="Sealed runs recorded in provevi with hash-chained events, staged input snapshots, committed bundles, and policy-filtered replay."
                      uri="run://org/domain/env/project/experiment/<run_id>"
                      docPath="nouns-and-uris.html"
                    />
                  </p>
                  <p className="mt-2 text-2xl font-semibold text-white">{runsSummary?.total ?? 0}</p>
                  <p className="mt-1 text-xs text-indigo-400">Inspect evidence, replay &amp; verify &rarr;</p>
                </div>

                <div
                  role="button"
                  tabIndex={0}
                  onClick={() => onNavigate("/data")}
                  onKeyDown={(e) => e.key === "Enter" && onNavigate("/data")}
                  className="cursor-pointer rounded-xl border border-slate-800 bg-slate-900 p-5 text-left transition hover:border-indigo-500/70"
                >
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">
                    Catalog &amp; Systems
                    <HelpTip
                      title="Catalog & Systems"
                      body="Browse logical data:// and files:// URIs resolved to S3, lakeFS, or rooted LocalStore (.provcat/) commits, plus store and scheme config."
                      uri="data://org/domain/env/<path>"
                      docPath="nouns-and-uris.html"
                    />
                  </p>
                  <p className="mt-2 text-sm font-semibold text-emerald-400">
                    {health?.evidence_configured ? "Evidence DB online" : "Catalog ready"}
                  </p>
                  <p className="mt-1 text-xs text-indigo-400">Browse datasets, commits &amp; lineage &rarr;</p>
                </div>
              </div>

              <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5 text-xs">
                <h2 className="text-sm font-semibold text-white">
                  Workspace Hierarchy &amp; URI Grammar
                  <HelpTip
                    title="org / domain / env"
                    body="org is the corporate tenant isolation boundary; domain is a business area, team, or person inside that tenant; env is the environment (dev, staging, prod)."
                    docPath="nouns-and-uris.html"
                  />
                </h2>
                <div className="mt-3 flex flex-wrap items-center gap-2 font-mono text-[11px] text-slate-300">
                  <span className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-indigo-300">
                    org (tenant) / domain / env
                  </span>
                  <span className="text-slate-500">&rarr;</span>
                  <button
                    type="button"
                    onClick={() => onNavigate("/projects")}
                    className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-emerald-300 hover:border-emerald-500"
                  >
                    project://org/domain/env/project
                  </button>
                  <span className="text-slate-500">&rarr;</span>
                  <button
                    type="button"
                    onClick={() => onNavigate("/apps")}
                    className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-sky-300 hover:border-sky-500"
                  >
                    app://.../project/app
                  </button>
                  <span className="text-slate-500">&amp;</span>
                  <button
                    type="button"
                    onClick={() => onNavigate("/experiments")}
                    className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-amber-300 hover:border-amber-500"
                  >
                    experiment://.../project/exp
                  </button>
                  <span className="text-slate-500">&rarr;</span>
                  <button
                    type="button"
                    onClick={() => onNavigate("/audit")}
                    className="rounded border border-slate-700 bg-slate-950 px-2.5 py-1 text-purple-300 hover:border-purple-500"
                  >
                    run://.../project/exp/&lt;run_id&gt;
                  </button>
                </div>
              </section>
            </section>
          )}

          {route.section === "waits" && (
            <WaitsView
              waitId={route.waitId}
              initialStatus={route.waitStatus}
              initialKind={route.waitKind}
              initialRole={route.waitRole}
              initialExecutionId={route.waitExecutionId}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
              onActiveCountChange={setActiveWaitsCount}
            />
          )}

          {route.section === "projects" && (
            <ProjectsView
              appUri={route.appUri}
              initialAppTab={route.appTab}
              appAssetSubpath={route.appAssetSubpath}
              initialKindFilter={route.appsKindFilter}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "apps" && (
            <AppsView
              appUri={route.userAppUri}
              initialTab={route.userAppTab}
              initialProject={route.userAppProject}
              initialStatus={route.userAppStatus}
              initialSurface={route.userAppSurface}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "models" && (
            <ModelsView
              modelUri={route.modelUri}
              initialTab={route.modelTab}
              versionAt={route.modelAt}
              initialProvider={route.modelProvider}
              initialEnv={route.modelEnv}
              defaultOrg={session.principal.org}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "agents" && (
            <AgentsView
              agentUri={route.agentUri}
              initialTab={route.agentTab}
              versionAt={route.agentAt}
              indexTab={route.agentIndexTab}
              observedAgentName={route.observedAgentName}
              diffLeft={route.agentDiffLeft}
              diffRight={route.agentDiffRight}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "profiles" && (
            <ProfilesView
              profileUri={route.profileUri}
              initialTab={route.profileTab}
              versionAt={route.profileAt}
              initialStatus={route.profileStatus}
              initialLevel={route.profileLevel}
              defaultOrg={session.principal.org}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "images" && (
            <ImagesView
              imageUri={route.imageUri}
              initialTab={route.imageTab}
              versionAt={route.imageAt}
              initialOrigin={route.imageOrigin}
              initialKind={route.imageKind}
              initialSourceKind={route.imageSourceKind}
              initialEnv={route.imageEnv}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "experiments" && (
            <ExperimentsView
              experimentUri={route.experimentUri}
              compareUris={route.compareUris}
              isComparePage={route.pathname === "/experiments/compare"}
              typeFilter={route.expTypeFilter}
              appFilter={route.expAppFilter}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "evaluations" && (
            <EvalWorkbenchView
              initialTab={route.evalTab}
              initialAssetSubpath={route.evalAssetSubpath}
              initialExperiment={route.evalExperiment}
              initialRunId={route.evalRunId}
              initialFilters={route.evalFilters}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              mlflowConfigured={Boolean(health?.mlflow_configured)}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "data" && (
            <DataView
              dataUri={route.dataUri}
              initialSubTab={route.dataTab}
              schemeFilter={route.dataScheme}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "audit" && (
            <RunsView
              runId={route.runId}
              runTab={route.runTab}
              initialAuditTab={route.auditTab}
              initialStatusFilter={route.auditStatus}
              initialAgentName={route.auditAgent}
              defaultOrg={session.principal.org}
              defaultActor={session.principal.actor}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}

          {route.section === "systems" && (
            <SystemsView
              initialTab={route.systemsTab}
              searchQuery={route.q}
              onNavigate={onNavigate}
              onAuthExpired={onAuthExpired}
            />
          )}
        </main>
      </div>
    </div>
  );
}
