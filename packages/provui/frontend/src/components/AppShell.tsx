import { useEffect, useState } from "react";
import { ApiError, fetchDashboard, fetchSystemHealth, fetchTours } from "../api";
import {
  ROLES,
  SECTIONS,
  type DashboardSummary,
  type Role,
  type SectionId,
  type SessionResponse,
  type SystemHealth,
  type ToursResponse,
} from "../types";
import type { NavState } from "../urlState";
import { CatalogView } from "./CatalogView";

interface AppShellProps {
  session: SessionResponse;
  nav: NavState;
  onNavigate: (next: Partial<NavState>, opts?: { replace?: boolean }) => void;
  onLogout: () => Promise<void>;
  onAuthExpired: () => void;
}

export function AppShell({ session, nav, onNavigate, onLogout, onAuthExpired }: AppShellProps) {
  const [health, setHealth] = useState<SystemHealth | null>(null);
  const [dashboard, setDashboard] = useState<DashboardSummary | null>(null);
  const [tours, setTours] = useState<ToursResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setError(null);
    Promise.all([fetchSystemHealth(), fetchDashboard(nav.role), fetchTours()])
      .then(([h, d, t]) => {
        if (!active) return;
        setHealth(h);
        setDashboard(d);
        setTours(t);
      })
      .catch((err: unknown) => {
        if (!active) return;
        if (err instanceof ApiError && err.status === 401) {
          onAuthExpired();
          return;
        }
        setError(err instanceof Error ? err.message : "Failed to load workspace status.");
        setDashboard(null);
      });
    return () => {
      active = false;
    };
  }, [nav.role, onAuthExpired]);

  const filteredTours = (tours?.tours ?? []).filter((entry) => {
    const q = nav.q.trim().toLowerCase();
    if (!q) return true;
    return (
      entry.title.toLowerCase().includes(q) ||
      entry.package.toLowerCase().includes(q) ||
      entry.summary.toLowerCase().includes(q)
    );
  });

  return (
    <div className="flex min-h-screen flex-col bg-slate-950 text-slate-100">
      <header className="sticky top-0 z-10 flex flex-wrap items-center justify-between gap-4 border-b border-slate-800 bg-slate-900/95 px-6 py-3 backdrop-blur">
        <div className="flex items-center gap-3">
          <span className="text-base font-semibold tracking-tight text-white">MahaCata</span>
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
            value={nav.q}
            onChange={(e) => onNavigate({ q: e.target.value })}
            placeholder="Filter URI, run ID or tour..."
            className="w-56 rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm text-white placeholder-slate-500 focus:border-indigo-500 focus:outline-none"
          />

          <label className="flex items-center gap-2 text-xs font-medium text-slate-400">
            <span>View</span>
            <select
              aria-label="Stakeholder View"
              value={nav.role}
              onChange={(e) => onNavigate({ role: e.target.value as Role })}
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
        <nav aria-label="Primary navigation" className="w-60 shrink-0 border-r border-slate-800 bg-slate-900/50 p-4">
          <ul className="space-y-1">
            {SECTIONS.map((item) => {
              const active = nav.section === item.id;
              return (
                <li key={item.id}>
                  <button
                    type="button"
                    onClick={() => onNavigate({ section: item.id as SectionId })}
                    className={`flex w-full items-center justify-between rounded-lg px-3 py-2 text-left text-sm transition ${
                      active
                        ? "bg-indigo-600/20 font-semibold text-indigo-300 ring-1 ring-indigo-500/40"
                        : "text-slate-300 hover:bg-slate-800/70 hover:text-white"
                    }`}
                  >
                    <span>{item.label}</span>
                    <span className="text-[11px] text-slate-500">{item.phase}</span>
                  </button>
                </li>
              );
            })}
          </ul>
        </nav>

        <main className="flex-1 p-8">
          {error && (
            <div role="alert" className="mb-6 rounded-lg border border-rose-800 bg-rose-950/60 px-4 py-3 text-sm text-rose-200">
              {error}
            </div>
          )}

          {nav.section === "dashboard" && (
            <section className="space-y-6">
              <div>
                <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">
                  Stakeholder view: {dashboard?.title ?? nav.role}
                </p>
                <h1 className="mt-1 text-2xl font-semibold text-white">
                  Welcome, {session.principal.display_name}
                </h1>
                <p className="mt-2 max-w-2xl text-sm text-slate-400">{dashboard?.focus}</p>
              </div>

              <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
                <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">Identity</p>
                  <p className="mt-2 text-sm font-semibold text-white">{session.principal.actor}</p>
                  <p className="mt-1 text-xs text-slate-400">
                    Roles: {session.principal.roles.join(", ")} ({session.auth_provider})
                  </p>
                </div>

                <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">Route Guard</p>
                  <p className="mt-2 text-sm font-semibold text-emerald-400">
                    {health?.grant.decision ?? "grant"} ({health?.grant.policy ?? "allow_all"})
                  </p>
                  <p className="mt-1 font-mono text-xs text-slate-400">{health?.grant.id ?? "..."}</p>
                </div>

                <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                  <p className="text-xs font-medium uppercase tracking-wider text-slate-400">Data Catalog</p>
                  <p className="mt-2 truncate font-mono text-xs font-semibold text-white">
                    {health?.catalog_backend === "etcd"
                      ? `etcd (${health.catalog_location})`
                      : health?.catalog_backend === "yaml"
                        ? "Catalog config loaded"
                        : "Default catalog"}
                  </p>
                  <p className="mt-1 text-xs text-slate-400">
                    {health?.catalog_writable ? "Writable" : "Read-only"} &middot;{" "}
                    {health?.evidence_configured ? "Lineage DB connected" : "No lineage DB"}
                  </p>
                  <button
                    type="button"
                    onClick={() => onNavigate({ section: "catalog", tab: "data" })}
                    className="mt-2 text-xs font-medium text-indigo-400 hover:text-indigo-300"
                  >
                    Browse Catalog Data &rarr;
                  </button>
                </div>
              </div>
            </section>
          )}

          {nav.section === "catalog" && (
            <CatalogView nav={nav} onNavigate={onNavigate} onAuthExpired={onAuthExpired} />
          )}

          {nav.section === "tours" && (
            <section className="space-y-6">
              <div>
                <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Tutorials &amp; Tours</p>
                <h1 className="mt-1 text-2xl font-semibold text-white">Allowlisted MahaCata Walkthroughs</h1>
                <p className="mt-2 text-sm text-slate-400">
                  {tours?.execution_note ??
                    "Interactive out-of-process tour execution arrives with the Phase 3 job queue."}
                </p>
              </div>

              <div className="grid gap-4 md:grid-cols-2">
                {filteredTours.map((tour) => (
                  <article key={tour.id} className="rounded-xl border border-slate-800 bg-slate-900 p-5">
                    <div className="flex items-start justify-between gap-2">
                      <div>
                        <h2 className="text-base font-semibold text-white">{tour.title}</h2>
                        <p className="mt-0.5 font-mono text-xs text-slate-400">{tour.script}</p>
                      </div>
                      <div className="flex shrink-0 items-center gap-1.5">
                        <span className="rounded-md border border-indigo-800 bg-indigo-950/60 px-2 py-0.5 text-xs text-indigo-300">
                          {tour.app_kind}
                        </span>
                        <span className="rounded-md border border-slate-700 bg-slate-800 px-2 py-0.5 text-xs text-slate-300">
                          {tour.package}
                        </span>
                      </div>
                    </div>
                    <p className="mt-3 text-sm text-slate-300">{tour.summary}</p>
                    <div className="mt-4 flex flex-wrap items-center justify-between gap-2 text-xs text-slate-400">
                      <span>{tour.supports_online ? "Supports --online" : "Offline only"}</span>
                      <div className="flex items-center gap-2">
                        <button
                          type="button"
                          onClick={() => onNavigate({ section: "catalog", tab: "apps" })}
                          className="rounded-md border border-indigo-800 px-2.5 py-1 font-medium text-indigo-300 hover:bg-indigo-950"
                        >
                          Catalog Apps
                        </button>
                        <button
                          type="button"
                          disabled={!tours?.execution_enabled}
                          className="rounded-md border border-slate-700 px-3 py-1 font-medium text-slate-400 disabled:cursor-not-allowed disabled:opacity-60"
                        >
                          Run in Phase 3
                        </button>
                      </div>
                    </div>
                  </article>
                ))}
              </div>
            </section>
          )}

          {nav.section !== "dashboard" && nav.section !== "catalog" && nav.section !== "tours" && (
            <section className="rounded-xl border border-slate-800 bg-slate-900 p-8">
              <p className="text-xs font-semibold uppercase tracking-widest text-indigo-400">Upcoming phase</p>
              <h1 className="mt-1 text-2xl font-semibold capitalize text-white">{nav.section}</h1>
              <p className="mt-2 max-w-xl text-sm text-slate-400">
                Authentication, route guards and the Phase 2 Catalog UI are active. Runs, Evidence and Governance
                workflows connect in Phases 3 through 5.
              </p>
            </section>
          )}
        </main>
      </div>
    </div>
  );
}
