import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, Outlet, useParams } from "react-router-dom";
import { checkHealth, getInstanceInfo } from "../api/client";
import { AuthStatus, ProxyAuthStatus, SignInPanel } from "./Auth";
import { KindIcon } from "./KindIcon";
import { proxyAuthEnabled } from "../lib/auth";
import { formatBytes, formatCompactCount, formatCount } from "../lib/format";
import {
  applyColorTheme,
  applyTheme,
  COLOR_THEMES,
  cookieColorTheme,
  initialTheme,
  persistColorTheme,
  persistTheme,
  resolveColorTheme,
  type Theme,
} from "../lib/theme";

function ThemeToggle() {
  const [theme, setTheme] = useState<Theme>(initialTheme);
  useEffect(() => applyTheme(theme), [theme]);
  useEffect(() => {
    const media = window.matchMedia?.("(prefers-color-scheme: light)");
    const followSystem = () => setTheme(initialTheme());
    media?.addEventListener?.("change", followSystem);
    return () => media?.removeEventListener?.("change", followSystem);
  }, []);
  const next: Theme = theme === "dark" ? "light" : "dark";
  const flip = () => {
    persistTheme(next);
    setTheme(next);
  };
  return (
    <button
      type="button"
      className="theme-toggle"
      onClick={flip}
      title={`Switch to ${next} mode`}
      aria-label={`Switch to ${next} mode`}
    >
      {theme === "dark" ? "☀" : "☾"}
    </button>
  );
}

/**
 * Per-browser palette override, persisted in the `hoglake-color-theme`
 * cookie. Applies on every change rather than on commit, so arrowing
 * through the list previews each palette live; "instance" clears the
 * cookie and returns to the server's `ui_theme` (named in the option when
 * the instance has one).
 */
function ColorThemePicker() {
  const { data } = useQuery({
    queryKey: ["instance-info"],
    queryFn: getInstanceInfo,
    staleTime: Infinity,
    retry: false,
  });
  const instanceTheme = data?.ui_theme?.trim().toLowerCase();
  const [override, setOverride] = useState<string>(() => {
    const cookie = cookieColorTheme()?.trim().toLowerCase();
    return COLOR_THEMES.some((t) => t === cookie) ? (cookie as string) : "";
  });
  const choose = (value: string) => {
    setOverride(value);
    persistColorTheme(value || undefined);
    applyColorTheme(resolveColorTheme(data?.ui_theme));
  };
  const instanceLabel = COLOR_THEMES.some((t) => t === instanceTheme)
    ? `instance (${instanceTheme})`
    : "instance (default)";
  return (
    <select
      className="color-theme-picker"
      value={override}
      onChange={(e) => choose(e.target.value)}
      title="Color theme for this browser"
      aria-label="Color theme"
    >
      <option value="">{instanceLabel}</option>
      {COLOR_THEMES.map((name) => (
        <option key={name} value={name}>
          {name}
        </option>
      ))}
    </select>
  );
}

function useInstanceAppearance() {
  // Shares the fetch-once ["instance-info"] key with the badges below, so
  // naming the tab costs no extra request.
  const { data } = useQuery({
    queryKey: ["instance-info"],
    queryFn: getInstanceInfo,
    staleTime: Infinity,
    retry: false,
  });
  const name = data?.name;
  // Runs once before /v1/info answers (cookie only) and again with the
  // instance's choice; the cookie overrides it either way.
  useEffect(() => applyColorTheme(resolveColorTheme(data?.ui_theme)), [data?.ui_theme]);
  useEffect(() => {
    // The instance name leads: browser tabs truncate from the RIGHT, and
    // when several hoglake consoles are open the discriminator is the
    // only part worth keeping legible at a few characters wide. An
    // unnamed instance keeps the bare product name rather than showing a
    // separator with nothing before it.
    document.title = name ? `${name} · hoglake` : "hoglake";
  }, [name]);
}

function InstanceName() {
  const { data } = useQuery({
    queryKey: ["instance-info"],
    queryFn: getInstanceInfo,
    staleTime: Infinity,
    retry: false,
  });
  if (!data?.name) return null;
  return <span className="instance-name">{data.name}</span>;
}

function ServerVersion() {
  // Shares the fetch-once key with InstanceName: both read identity that
  // cannot change without the server restarting, which drops the query.
  const { data } = useQuery({
    queryKey: ["instance-info"],
    queryFn: getInstanceInfo,
    staleTime: Infinity,
    retry: false,
  });
  if (!data?.version) return null;
  // The version alone cannot tell two deploys apart: it stays constant
  // between releases. The build stamp is what names WHICH build is live,
  // and it is absent on anything not packaged by the pipeline.
  const title = data.build
    ? `Running hoglake server version ${data.version}, build ${data.build} ` +
      "(the packaging stamp, UTC; GET /v1/info)"
    : `Running hoglake server version ${data.version}, built locally ` +
      "(no pipeline build stamp; GET /v1/info)";
  return (
    <span className="server-version" title={title}>
      v{data.version}
      {data.build && <span className="server-build">+{data.build}</span>}
    </span>
  );
}

function InstanceTotals() {
  // Same endpoint as InstanceName under its own key: the name is
  // fetch-once (staleTime Infinity), the totals refresh. The server
  // caches them (~60s), so the refetch matches that cadence.
  const { data } = useQuery({
    queryKey: ["instance-totals"],
    queryFn: getInstanceInfo,
    refetchInterval: 60_000,
    refetchIntervalInBackground: false,
    retry: false,
  });
  if (!data) return null;
  const unsampled = data.unsampled_catalogs ?? 0;
  const catalogs = `${unsampled} catalog${unsampled === 1 ? "" : "s"}`;
  if (data.total_size_bytes === undefined) {
    // Sampled, but no catalog has published totals yet (the window
    // after an upgrade that adds them): say so rather than nothing,
    // which looks the same as the boot window and never resolves.
    if (unsampled === 0) return null;
    return (
      <span
        className="instance-totals"
        title={
          `Live totals are not known yet: ${catalogs} awaiting the ` +
          "maintenance summary's first published generation"
        }
      >
        sampling {catalogs}…
      </span>
    );
  }
  return (
    <span
      className="instance-totals"
      title={
        `${data.total_size_bytes} bytes, ${formatCount(data.total_rows)} ` +
        "rows registered across all live data files (rows are gross of " +
        "deletion-vector masking; refreshed by the server's metrics sampler)" +
        (unsampled > 0 ? `; ${catalogs} not yet sampled and left out` : "")
      }
    >
      {formatBytes(data.total_size_bytes)} ·{" "}
      {formatCompactCount(data.total_rows)} rows
      {unsampled > 0 ? ` · ${unsampled} unsampled` : ""}
    </span>
  );
}

function HealthIndicator() {
  const { data, isPending } = useQuery({
    queryKey: ["healthz"],
    queryFn: checkHealth,
    refetchInterval: 10_000,
    refetchIntervalInBackground: false,
  });
  const state = isPending ? "unknown" : data ? "ok" : "down";
  const label = isPending ? "checking" : data ? "healthy" : "unreachable";
  const tooltip = isPending
    ? "Polling GET /healthz (every 10s)…"
    : data
      ? "GET /healthz → 200: the server is up and its catalog Postgres " +
        "answered a readiness query (SELECT 1). Polled every 10s."
      : "GET /healthz failed: the server is down, unreachable, or up but " +
        "unable to reach its catalog Postgres (readiness returns 503 on a " +
        "dead pool). Polled every 10s.";
  return (
    <span className={`health health-${state}`} title={tooltip}>
      <span className="health-dot" aria-hidden="true" />
      {label}
    </span>
  );
}

function Breadcrumbs() {
  const { catalog, namespace, table, view } = useParams();
  // The leaf is a table or a view, never both: each has its own route.
  const leaf = table ?? view;
  // Only meaningful inside a catalog: on /, /metrics, /database and the
  // maintenance pages there is no catalog to navigate back to, so the
  // trail renders nothing rather than a bare "catalogs" stub.
  if (!catalog) return null;
  return (
    <nav className="breadcrumbs" aria-label="Breadcrumb">
      <Link to="/">catalogs</Link>
      <span className="crumb-sep">/</span>
      <Link to={`/catalogs/${encodeURIComponent(catalog)}`}>{catalog}</Link>
      {namespace && (
        <>
          <span className="crumb-sep">/</span>
          <Link
            to={`/catalogs/${encodeURIComponent(catalog)}/namespaces/${encodeURIComponent(namespace)}`}
          >
            {namespace}
          </Link>
        </>
      )}
      {namespace && leaf && (
        <>
          <span className="crumb-sep">/</span>
          <span className="crumb-current">
            <KindIcon kind={table ? "table" : "view"} />
            {leaf}
          </span>
        </>
      )}
    </nav>
  );
}

const RELEASES_URL = "https://github.com/PostHog/hoglake/releases";

function releaseNotesUrl(version: string | undefined): string {
  // A plain X.Y.Z links to its tag. main carries the LAST released
  // version (Sampo; AGENTS.md § Versioning), so a main build links to
  // that release's notes. BuildInfo answers "unknown" when it cannot
  // read its version, and anything not X.Y.Z lands on the newest release.
  return version && /^\d+\.\d+\.\d+$/.test(version)
    ? `${RELEASES_URL}/tag/v${version}`
    : `${RELEASES_URL}/latest`;
}

function Footer() {
  const { data } = useQuery({
    queryKey: ["instance-info"],
    queryFn: getInstanceInfo,
    staleTime: Infinity,
    retry: false,
  });
  return (
    <footer className="footer">
      <span>Copyright 2026 PostHog, Inc.</span>
      <a href={releaseNotesUrl(data?.version)} target="_blank" rel="noreferrer">
        Release notes
      </a>
    </footer>
  );
}

export function Layout() {
  useInstanceAppearance();
  const managed = proxyAuthEnabled();
  return (
    <div className="app">
      <header className="topbar">
        <Link to="/" className="brand">
          hoglake
        </Link>
        <ServerVersion />
        <InstanceName />
        <InstanceTotals />
        <div className="topbar-right">
          <Link to="/maintenance">maintenance</Link>
          <Link to="/database">database</Link>
          <Link to="/metrics">metrics</Link>
          <a href="/openapi.yaml" target="_blank" rel="noreferrer">
            openapi.yaml
          </a>
          {managed ? <ProxyAuthStatus /> : <AuthStatus />}
          <ThemeToggle />
          <ColorThemePicker />
          <HealthIndicator />
        </div>
      </header>
      {!managed && <SignInPanel />}
      <Breadcrumbs />
      <main className="content">
        <Outlet />
      </main>
      <Footer />
    </div>
  );
}
