import { useEffect, useState } from "react";

interface Result<T> {
  path: string;
  rows: T[] | null;
  failed: boolean;
}

// Only the current query may publish a result. Keep its last good answer on a
// transient failure, but never show another query's rows while this one loads.
export function useRows<T>(path: string | null) {
  const [result, setResult] = useState<Result<T> | null>(null);
  useEffect(() => {
    setResult(null);
    if (!path) return;
    const url = path;
    const controller = new AbortController();
    let timer: number;
    let rows: T[] | null = null;
    async function refresh() {
      let failed = false;
      try {
        const response = await fetch("/api" + url, {
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15_000)]),
          cache: "no-store",
        });
        if (!response.ok) throw new Error(String(response.status));
        const data = await response.json();
        if (!Array.isArray(data)) throw new Error("Expected an array");
        rows = data;
      } catch {
        failed = true;
      }
      if (controller.signal.aborted) return;
      setResult({ path: url, rows, failed });
      timer = window.setTimeout(refresh, 60_000);
    }
    void refresh();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [path]);
  return result?.path === path ? result : { rows: null, failed: false };
}
