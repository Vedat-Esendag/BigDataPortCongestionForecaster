import { useEffect, useState } from "react";

interface Result<T> {
  path: string;
  rows: T | null;
  failed: boolean;
}

// Only the current query may publish a result. Keep its last good answer on a
// transient failure, but never show another query's rows while this one loads.
function useQuery<T>(path: string | null, list: boolean) {
  const [result, setResult] = useState<Result<T> | null>(null);
  useEffect(() => {
    setResult(null);
    if (!path) return;
    const url = path;
    const controller = new AbortController();
    let timer: number;
    let rows: T | null = null;
    let busy = false;
    async function refresh() {
      if (busy) return;
      busy = true;
      window.clearTimeout(timer);
      let failed = false;
      try {
        const response = await fetch("/api" + url, {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
          cache: "no-store",
        });
        if (!response.ok) throw new Error(String(response.status));
        const data = await response.json();
        if (!data || typeof data !== "object" || Array.isArray(data) !== list) {
          throw new Error("Unexpected API response");
        }
        rows = data;
      } catch {
        failed = true;
      }
      busy = false;
      if (controller.signal.aborted) return;
      setResult({ path: url, rows, failed });
      timer = window.setTimeout(refresh, 60_000);
    }
    const resume = () => { if (!document.hidden) void refresh(); };
    document.addEventListener("visibilitychange", resume);
    window.addEventListener("online", resume);
    void refresh();
    return () => {
      document.removeEventListener("visibilitychange", resume);
      window.removeEventListener("online", resume);
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [path, list]);
  return result?.path === path ? result : { rows: null, failed: false };
}

export function useRows<T>(path: string | null) {
  return useQuery<T[]>(path, true);
}

export function useRecord<T>(path: string | null) {
  const { rows, failed } = useQuery<T>(path, false);
  return { data: rows, failed };
}
