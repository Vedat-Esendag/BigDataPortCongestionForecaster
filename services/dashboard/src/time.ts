// Times on the page are Danish (Europe/Copenhagen), whatever the viewer's own zone: the header
// says so once. The API sends UTC. Pure functions, tested in time.test.ts.

export const ZONE = "Europe/Copenhagen";

const parts = (iso: string | number | Date, options: Intl.DateTimeFormatOptions) => {
  const map: Record<string, string> = {};
  for (const p of new Intl.DateTimeFormat("en-GB", { timeZone: ZONE, ...options }).formatToParts(
    new Date(iso),
  )) {
    // en-GB writes "Sept"; every other short month has three letters
    map[p.type] = p.type === "month" && p.value === "Sept" ? "Sep" : p.value;
  }
  return map;
};

// "16:05"
export function clock(iso: string | number | Date): string {
  const p = parts(iso, { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  return `${p.hour}:${p.minute}`;
}

// "15 Dec"
export function day(iso: string | number | Date): string {
  const p = parts(iso, { day: "numeric", month: "short" });
  return `${p.day} ${p.month}`;
}

// "Tue 15 Dec"
export function weekdayDay(iso: string | number | Date): string {
  const p = parts(iso, { weekday: "short", day: "numeric", month: "short" });
  return `${p.weekday} ${p.day} ${p.month}`;
}

// "Tue 15 Dec 16:05"
export function dayClock(iso: string | number | Date): string {
  return `${weekdayDay(iso)} ${clock(iso)}`;
}

// The Danish calendar date, "2026-12-15", for grouping by day.
export function dateKey(iso: string | number | Date): string {
  const p = parts(iso, { year: "numeric", month: "2-digit", day: "2-digit" });
  return `${p.year}-${p.month}-${p.day}`;
}

// 0 = Monday ... 6 = Sunday, in Danish time.
export function weekday(iso: string | number | Date): number {
  const p = parts(iso, { weekday: "short" });
  return ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"].indexOf(p.weekday);
}

// 0 to 23, in Danish time.
export function hour(iso: string | number | Date): number {
  return Number(parts(iso, { hour: "2-digit", hourCycle: "h23" }).hour);
}

export const WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];
export const WEEKDAYS_SHORT = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

// Minutes between two times (b - a).
export function minutesBetween(a: string | number, b: string | number): number {
  return (new Date(b).getTime() - new Date(a).getTime()) / 60_000;
}

// 510 -> "8 h 30 min", 12 -> "12 min", 2950 -> "2 d 1 h". Rounds to whole minutes first.
export function duration(minutes: number | null | undefined): string {
  if (minutes === null || minutes === undefined || !Number.isFinite(minutes)) return "unknown";
  const total = Math.round(Math.abs(minutes));
  const d = Math.floor(total / 1440);
  const h = Math.floor((total % 1440) / 60);
  const m = total % 60;
  if (d > 0) return h > 0 ? `${d} d ${h} h` : `${d} d`;
  return h > 0 ? `${h} h ${m} min` : `${m} min`;
}

// 331 -> "5 h 31", 60 -> "1 h", 9 -> "9 min": a gap between two times, short.
export function shortDuration(minutes: number): string {
  const h = Math.floor(minutes / 60);
  const m = minutes % 60;
  if (!h) return `${m} min`;
  return m ? `${h} h ${String(m).padStart(2, "0")}` : `${h} h`;
}

// A count with its noun: 1 -> "1 vessel", 12 -> "12 vessels", 1500 -> "1,500 visits".
export function plural(n: number, noun: string): string {
  return `${n.toLocaleString("en-GB")} ${noun}${n === 1 ? "" : "s"}`;
}

// "how long ago", for status lines: "4 min ago", "2 h 10 min ago".
export function ago(iso: string, now: number): string {
  const minutes = (now - new Date(iso).getTime()) / 60_000;
  if (minutes < 1) return "just now";
  return `${duration(minutes)} ago`;
}

// The current time. In development a `?now=<ISO time>` in the URL replaces it, so the fixture
// data (recorded on 14 to 16 Dec) can be viewed as if it were live. A production build ignores it.
export function now(): number {
  if (import.meta.env?.DEV) {
    const forced = new URLSearchParams(window.location.search).get("now");
    if (forced && Number.isFinite(Date.parse(forced))) return Date.parse(forced);
  }
  return Date.now();
}
