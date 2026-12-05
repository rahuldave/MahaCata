import { useCallback, useEffect, useState } from "react";
import { fetchMe, logout } from "./api";
import { AppShell } from "./components/AppShell";
import { LoginForm } from "./components/LoginForm";
import type { SessionResponse } from "./types";
import { buildNavSearch, parseNavState, type NavState } from "./urlState";

export function App() {
  const [session, setSession] = useState<SessionResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [nav, setNav] = useState<NavState>(() => parseNavState(window.location.search, "researcher"));

  useEffect(() => {
    let active = true;
    fetchMe()
      .then((data) => {
        if (!active) return;
        setSession(data);
        setNav(parseNavState(window.location.search, data.active_role));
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
      setNav(parseNavState(window.location.search, session?.active_role ?? "researcher"));
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, [session?.active_role]);

  const handleNavigate = useCallback(
    (patch: Partial<NavState>, opts?: { replace?: boolean }) => {
      const next: NavState = { ...nav, ...patch };
      setNav(next);
      const search = buildNavSearch(next);
      if (window.location.search !== search) {
        const onlyQueryChanged = patch.section === undefined && patch.role === undefined && patch.q !== undefined;
        if (opts?.replace || onlyQueryChanged) {
          window.history.replaceState(null, "", `${window.location.pathname}${search}`);
        } else {
          window.history.pushState(null, "", `${window.location.pathname}${search}`);
        }
      }
    },
    [nav],
  );

  const handleLoginSuccess = useCallback((data: SessionResponse) => {
    setSession(data);
    const next = parseNavState(window.location.search, data.active_role);
    setNav(next);
    window.history.replaceState(null, "", `${window.location.pathname}${buildNavSearch(next)}`);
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
      window.history.replaceState(null, "", window.location.pathname);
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
      nav={nav}
      onNavigate={handleNavigate}
      onLogout={handleLogout}
      onAuthExpired={handleAuthExpired}
    />
  );
}
