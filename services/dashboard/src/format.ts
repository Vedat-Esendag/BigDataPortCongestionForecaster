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
