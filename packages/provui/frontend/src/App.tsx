import { useCallback, useEffect, useState } from "react";
import { fetchMe, logout } from "./api";
import { AppShell } from "./components/AppShell";
import { LoginForm } from "./components/LoginForm";
import type { Role, SessionResponse } from "./types";
import { parseRoute, withPreservedParams, type RouteState } from "./urlState";

export function App() {
  const [session, setSession] = useState<SessionResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [route, setRoute] = useState<RouteState>(() =>
    parseRoute(window.location.pathname, window.location.search, "researcher"),
  );

  useEffect(() => {
    let active = true;
    fetchMe()
      .then((data) => {
        if (!active) return;
        setSession(data);
        setRoute(parseRoute(window.location.pathname, window.location.search, data.active_role));
      })
      .catch(() => {
        if (!active) return;
        setSession(null);
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    const onPopState = () => {
      setRoute(parseRoute(window.location.pathname, window.location.search, session?.active_role ?? "researcher"));
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, [session?.active_role]);

  const handleNavigate = useCallback(
    (targetPath: string, opts?: { replace?: boolean }) => {
      const defaultRole = session?.active_role ?? "researcher";
      const fullUrl = withPreservedParams(targetPath, route.role, defaultRole);
      const url = new URL(fullUrl, window.location.origin);
      const next = parseRoute(url.pathname, url.search, defaultRole);
      setRoute(next);
      const current = `${window.location.pathname}${window.location.search}`;
      const desired = `${url.pathname}${url.search}`;
      if (current !== desired) {
        if (opts?.replace) {
          window.history.replaceState(null, "", desired);
        } else {
          window.history.pushState(null, "", desired);
        }
      }
    },
    [route.role, session?.active_role],
  );

  const handleRoleChange = useCallback(
    (newRole: Role) => {
      const defaultRole = session?.active_role ?? "researcher";
      const params = new URLSearchParams(window.location.search);
      if (newRole === defaultRole) {
        params.delete("role");
      } else {
        params.set("role", newRole);
      }
      const qs = params.toString();
      const desired = qs ? `${window.location.pathname}?${qs}` : window.location.pathname;
      window.history.replaceState(null, "", desired);
      setRoute(parseRoute(window.location.pathname, qs ? `?${qs}` : "", defaultRole));
    },
    [session?.active_role],
  );

  const handleSearchChange = useCallback(
    (q: string) => {
      const defaultRole = session?.active_role ?? "researcher";
      const params = new URLSearchParams(window.location.search);
      if (q.trim()) {
        params.set("q", q);
      } else {
        params.delete("q");
      }
      const qs = params.toString();
      const desired = qs ? `${window.location.pathname}?${qs}` : window.location.pathname;
      window.history.replaceState(null, "", desired);
      setRoute(parseRoute(window.location.pathname, qs ? `?${qs}` : "", defaultRole));
    },
    [session?.active_role],
  );

  const handleLoginSuccess = useCallback((data: SessionResponse) => {
    setSession(data);
    if (window.location.pathname === "/login") {
      const params = new URLSearchParams(window.location.search);
      const nextRaw = params.get("next") ?? "/";
      const safeNext = nextRaw.startsWith("/") && !nextRaw.startsWith("//") ? nextRaw : "/";
      const url = new URL(safeNext, window.location.origin);
      window.history.replaceState(null, "", `${url.pathname}${url.search}`);
      setRoute(parseRoute(url.pathname, url.search, data.active_role));
      return;
    }
    setRoute(parseRoute(window.location.pathname, window.location.search, data.active_role));
  }, []);

  const handleAuthExpired = useCallback(() => {
    setSession(null);
  }, []);

  const handleLogout = useCallback(async () => {
    try {
      await logout();
    } catch {
      // Clear local session even if the server request fails.
    } finally {
      setSession(null);
      window.history.replaceState(null, "", "/");
    }
  }, []);

  if (loading) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-950 text-sm text-slate-400">
        Loading MahaCata...
      </div>
    );
  }

  if (!session) {
    return <LoginForm onSuccess={handleLoginSuccess} />;
  }

  return (
    <AppShell
      session={session}
      route={route}
      onNavigate={handleNavigate}
      onRoleChange={handleRoleChange}
      onSearchChange={handleSearchChange}
      onLogout={handleLogout}
      onAuthExpired={handleAuthExpired}
    />
  );
}
