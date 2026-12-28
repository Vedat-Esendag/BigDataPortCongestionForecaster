import { createContext, lazy, Suspense, useCallback, useContext, useEffect, useRef, useState } from "react";
import type { RunInfo } from "./api.ts";
import { ErrorBoundary, PageFailed, VesselFailed } from "./components/ErrorBoundary.tsx";
import { VesselPanel } from "./components/VesselPanel.tsx";
import { STALE_MIN } from "./settings.ts";
import { clock, now, weekdayDay } from "./time.ts";
import { useApi } from "./useApi.ts";

// Four pages, chosen by the address (#/now, #/history, #/vessels, #/data), and one vessel panel
// that any page can open. Now is the home page. The map's code loads only with the Now page.

const Now = lazy(() => import("./pages/Now.tsx"));
const History = lazy(() => import("./pages/History.tsx"));
const Vessels = lazy(() => import("./pages/Vessels.tsx"));
const Data = lazy(() => import("./pages/Data.tsx"));

const PAGES = [
  { path: "now", label: "Now", title: "Now" },
  { path: "history", label: "History", title: "History" },
  { path: "vessels", label: "Vessels", title: "Vessels" },
  { path: "data", label: "Data and accuracy", title: "Data and accuracy" },
] as const;
type PagePath = (typeof PAGES)[number]["path"];

function pageOf(address: string): PagePath {
  const p = address.replace(/^#\/?/, "").split("?")[0];
  return (PAGES.find((x) => x.path === p)?.path ?? "now") as PagePath;
}

export const OpenVessel = createContext<(mmsi: number) => void>(() => undefined);
export const useOpenVessel = () => useContext(OpenVessel);

export default function App() {
  const [address, setAddress] = useState(() => window.location.hash);
  const page = pageOf(address);
  const [vessel, setVessel] = useState<number | null>(null);
  const [opener, setOpener] = useState<HTMLElement | null>(null);

  useEffect(() => {
    const onHash = () => setAddress(window.location.hash);
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  // On a page change (not the first load), move focus to the page, as a full page load would
  const shownPage = useRef(page);
  useEffect(() => {
    const title = PAGES.find((p) => p.path === page)?.title ?? "Now";
    document.title = `${title}, Port Analysis Tool`;
    if (shownPage.current !== page) document.getElementById("main")?.focus();
    shownPage.current = page;
  }, [page]);

  const open = useCallback((mmsi: number) => {
    setOpener(document.activeElement as HTMLElement | null);
    setVessel(mmsi);
  }, []);
  const close = useCallback(() => {
    setVessel(null);
    opener?.focus();
  }, [opener]);

  return (
    <OpenVessel.Provider value={open}>
      <a className="skip-link" href="#main" onClick={(e) => { e.preventDefault(); document.getElementById("main")?.focus(); }}>
        Skip to the page
      </a>
      <header className="top">
        <div className="top-inner">
          <div className="brand">Port Analysis Tool</div>
          <nav className="nav" aria-label="Main">
            {PAGES.map((p) => (
              <a key={p.path} href={`#/${p.path}`} aria-current={page === p.path ? "page" : undefined}>
                {p.label}
              </a>
            ))}
          </nav>
          <RunStatus />
        </div>
      </header>
      <main id="main" tabIndex={-1}>
        <ErrorBoundary resetKey={address} fallback={<PageFailed />}>
          <Suspense fallback={<p className="loading">Loading the page</p>}>
            {page === "now" && <Now address={address} />}
            {page === "history" && <History />}
            {page === "vessels" && <Vessels />}
            {page === "data" && <Data />}
          </Suspense>
        </ErrorBoundary>
      </main>
      {vessel !== null && (
        <ErrorBoundary resetKey={vessel} fallback={<VesselFailed onClose={close} />}>
          <VesselPanel mmsi={vessel} onClose={close} />
        </ErrorBoundary>
      )}
    </OpenVessel.Provider>
  );
}

// "Last ETA run 16:15, Tue 15 Dec. All times Danish." The dot is blue while runs are fresh,
// red when the last run is older than STALE_MIN.
function RunStatus() {
  const runs = useApi<RunInfo[]>("/forecast/runs?limit=1", { pollMs: 60_000 });
  const last = runs.data?.[0];
  const stale = last ? now() - Date.parse(last.scored_at) > STALE_MIN * 60_000 : true;
  let text = "Loading the last ETA run.";
  if (runs.error && !last) text = "The last ETA run could not be loaded.";
  else if (runs.data && !last) text = "No ETA run stored yet.";
  else if (last) text = `Last ETA run ${clock(last.scored_at)}, ${weekdayDay(last.scored_at)}.`;
  return (
    <div className="top-status" role="status">
      <span className="dot" style={{ background: stale ? "#F97066" : "#8EC1E0" }} aria-hidden="true" />
      <span>
        {text} All times Danish.
      </span>
    </div>
  );
}
