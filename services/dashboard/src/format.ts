// Formatting helpers shared by the views. Pure functions, so they are tested on their own
// (format.test.ts, `npm test`).

// 510 -> "8 h 30 min", 12 -> "12 min", 6780 -> "113 h 0 min".
// Round to whole minutes first, then split: flooring the hours and rounding the rest separately
// turned 6779.97 into "112 h 60 min".
export function duration(minutes: number | null): string {
  if (minutes === null) return "unknown";
  const total = Math.round(minutes);
  const h = Math.floor(total / 60);
  const m = total % 60;
  return h > 0 ? `${h} h ${m} min` : `${m} min`;
}

// 0.873 -> "87 %", null -> "–". Chances are shown whole: one decimal would claim more than the
// calibration (checked per ship group and distance) supports.
export function percent(p: number | null): string {
  return p === null ? "–" : `${Math.round(p * 100)} %`;
}

// An expected count: 4.62 -> "4.6", 14.9 -> "15". Below 10 one decimal, since "about 1.4 large
// ships" says more than "1"; above it the decimal is noise.
export function expected(n: number | null): string {
  if (n === null) return "–";
  return n < 10 ? n.toFixed(1) : String(Math.round(n));
}

// The stretches of hours a flag is set in, for "gusts over the limit from 18:00 to 22:00".
// `hours` is in time order, one per hour; `end` is the hour after the last flagged one.
export interface Span {
  start: string;
  end: string;
}
export function spans<T extends { hour: string }>(
  hours: T[],
  flagged: (h: T) => boolean | null,
): Span[] {
  const out: Span[] = [];
  let start: string | null = null;
  let last: string | null = null;
  for (const h of hours) {
    if (flagged(h)) {
      start ??= h.hour;
      last = h.hour;
    } else if (start !== null && last !== null) {
      out.push({ start, end: nextHour(last) });
      start = last = null;
    }
  }
  if (start !== null && last !== null) out.push({ start, end: nextHour(last) });
  return out;
}

function nextHour(iso: string): string {
  return new Date(new Date(iso).getTime() + 3_600_000).toISOString();
}

// [1..8] in blocks of 3 -> [[1,2,3],[4,5,6],[7,8]].
export function blocks<T>(items: T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

// The largest value, or null when there is none.
export function largest(values: (number | null)[]): number | null {
  const known = values.filter((v): v is number => v !== null);
  return known.length ? Math.max(...known) : null;
}

// "9 Dec, 18:00" in UTC, like the rest of the dashboard; "–" without a time.
export function clock(iso: string | null): string {
  return iso
    ? new Date(iso).toLocaleString([], {
        day: "numeric",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
        timeZone: "UTC",
      })
    : "–";
}
