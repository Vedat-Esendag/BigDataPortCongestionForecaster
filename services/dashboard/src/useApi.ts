import { useCallback, useEffect, useState } from "react";

// One GET of the API, shared by every component that asks for the same path: the answer is kept
// for `maxAgeMs`, so moving between pages does not load /visits again. A path asked for with
// `pollMs` is fetched again on that beat while a component shows it. An answer that was already older
// than one beat when a component came to ask for it is not shown: it is from an earlier visit.
//
// state: loading (nothing yet), ok, or error (with what failed). After an error the last good
// answer stays visible, marked as failed, so a short outage does not blank the page.

export interface ApiState<T> {
  data: T | null;
  error: string | null;
  // The HTTP status behind `error`, null when the API did not answer at all. 404: no such run or vessel
  status: number | null;
  loading: boolean;
  // When the shown answer was received (ms), null before the first one
  receivedAt: number | null;
  retry: () => void;
}

interface Entry {
  data: unknown;
  error: string | null;
  status: number | null;
  receivedAt: number | null;
  pending: Promise<void> | null;
  listeners: Set<() => void>;
}

const cache = new Map<string, Entry>();
const TIMEOUT_MS = 20_000;

function entry(path: string): Entry {
  let e = cache.get(path);
  if (!e) {
    e = { data: null, error: null, status: null, receivedAt: null, pending: null, listeners: new Set() };
    cache.set(path, e);
  }
  return e;
}

// What the page says when a request fails: the endpoint and the reason, in plain words.
export function describeFailure(path: string, status: number | null, detail?: string): string {
  const what = path.split("?")[0];
  if (status === null) return `The API did not answer ${what} (${detail ?? "no connection"}).`;
  if (status === 503) return `The API answered ${what}, but its database is unavailable.`;
  if (status === 404) return `The API has no data for ${what} yet.`;
  return `The API answered ${what} with an error (HTTP ${status}).`;
}

async function load(path: string): Promise<void> {
  const e = entry(path);
  if (e.pending) return e.pending;
  e.pending = (async () => {
    try {
      const response = await fetch("/api" + path, {
        cache: "no-store",
        signal: AbortSignal.timeout(TIMEOUT_MS),
      });
      if (!response.ok) {
        let detail: string | undefined;
        try {
          detail = (await response.json()).detail;
        } catch {
          detail = undefined;
        }
        e.error = describeFailure(path, response.status, detail);
        e.status = response.status;
      } else {
        e.data = await response.json();
        e.error = null;
        e.status = null;
        e.receivedAt = Date.now();
      }
    } catch (error) {
      const reason = error instanceof DOMException && error.name === "TimeoutError" ? "timed out" : "no connection";
      e.error = describeFailure(path, null, reason);
      e.status = null;
    } finally {
      e.pending = null;
      e.listeners.forEach((l) => l());
    }
  })();
  return e.pending;
}

export function useApi<T>(
  path: string | null,
  { pollMs, maxAgeMs = 5 * 60_000 }: { pollMs?: number; maxAgeMs?: number } = {},
): ApiState<T> {
  const [, setTick] = useState(0);
  const [asked, setAsked] = useState(() => ({ path, at: Date.now() }));
  if (asked.path !== path) setAsked({ path, at: Date.now() });
  const retry = useCallback(() => {
    if (path) void load(path);
  }, [path]);

  useEffect(() => {
    if (!path) return;
    const e = entry(path);
    const listener = () => setTick((t) => t + 1);
    e.listeners.add(listener);
    const stale = e.receivedAt === null || Date.now() - e.receivedAt > (pollMs ?? maxAgeMs);
    if (stale || e.error) void load(path);
    const timer = pollMs ? window.setInterval(() => void load(path), pollMs) : undefined;
    return () => {
      e.listeners.delete(listener);
      if (timer) window.clearInterval(timer);
    };
  }, [path, pollMs, maxAgeMs]);

  if (!path) return { data: null, error: null, status: null, loading: false, receivedAt: null, retry };
  const e = entry(path);
  const leftover = pollMs !== undefined && e.receivedAt !== null && asked.at - e.receivedAt > pollMs;
  const data = leftover ? null : (e.data as T | null);
  return {
    data,
    error: e.error,
    status: e.status,
    loading: data === null && e.error === null,
    receivedAt: leftover ? null : e.receivedAt,
    retry,
  };
}
