import { useEffect, useState } from "react";
import { currentPositions, type LivePosition } from "./live";

const REFRESH_MS = 60_000;

// The ships to draw for `port`: GET /api/live every minute, kept to positions no older than
// MAX_AGE_MIN at each refresh. A failed refresh keeps the last answer, so ships disappear as they
// age instead of all at once; `failed` says the last refresh did not work.
export function useLive(port: string | null) {
  const [positions, setPositions] = useState<LivePosition[]>([]);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    setPositions([]);
    if (!port) return;
    const controller = new AbortController();
    let timer: number;
    let last: LivePosition[] = [];
    async function refresh() {
      try {
        const response = await fetch(`/api/live?port=${encodeURIComponent(port!)}`, {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
          cache: "no-store",
        });
        if (!response.ok) throw new Error(String(response.status));
        const data: LivePosition[] = await response.json();
        if (!Array.isArray(data)) throw new Error("Invalid live positions");
        last = data;
        if (controller.signal.aborted) return;
        setFailed(false);
      } catch {
        if (controller.signal.aborted) return;
        setFailed(true);
      }
      setPositions(currentPositions(last, Date.now()));
      timer = window.setTimeout(refresh, REFRESH_MS);
    }
    void refresh();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [port]);

  return { positions, failed };
}
