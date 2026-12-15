import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { QUALITIES, type MovementBucket, type QualityCounts } from "../types";

export type Bucket = "day" | "hour";

const total = (counts: QualityCounts) => QUALITIES.reduce((sum, q) => sum + counts[q], 0);

// "4 (3 complete, 1 incomplete)": the quality split behind one bar, for the tooltip.
const split = (counts: QualityCounts) => {
  const parts = QUALITIES.filter((q) => counts[q] > 0).map((q) => `${counts[q]} ${q}`);
  return `${total(counts)}${parts.length ? ` (${parts.join(", ")})` : ""}`;
};

// Buckets are UTC, so the labels are too: a day bucket "2026-10-01" is midnight UTC.
function label(bucket: string, size: Bucket): string {
  const date = new Date(size === "day" ? `${bucket}T00:00:00Z` : bucket);
  return size === "day"
    ? date.toLocaleDateString([], { day: "numeric", month: "short", timeZone: "UTC" })
    : date.toLocaleString([], { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", timeZone: "UTC" });
}

interface Props {
  eventsOnly?: boolean;
  failed: boolean;
  loading: boolean;
  movements: MovementBucket[];
  bucket: Bucket;
  onBucketChange: (bucket: Bucket) => void;
}

export function MovementsChart({ eventsOnly, failed, loading, movements, bucket, onBucketChange }: Props) {
  const data = movements.map((m) => ({
    label: label(m.bucket, bucket),
    Arrivals: total(m.arrivals),
    Departures: total(m.departures),
    arrivalsSplit: split(m.arrivals),
    departuresSplit: split(m.departures),
  }));

  return (
    <section aria-labelledby="movements-heading">
      <div className="section-head">
        <h2 id="movements-heading">Arrivals and departures per {bucket} (UTC)</h2>
        <select aria-label="Group by" value={bucket} onChange={(e) => onBucketChange(e.target.value as Bucket)}>
          <option value="day">per day</option>
          <option value="hour">per hour</option>
        </select>
      </div>
      {failed && <p role="alert">Could not refresh movements. {!loading && "Showing previous results. "}Retrying in one minute.</p>}
      {loading ? (
        <p>{failed ? "Movements unavailable." : "Loading movements..."}</p>
      ) : data.length === 0 ? (
        <p className="empty">No movements in this period.</p>
      ) : (
        <ResponsiveContainer width="100%" height={240}>
          {/* Four months are ~120 days, two bars each, in ~600 px. Recharts' default 4 px gap
              between a day's two bars left them under 1 px wide: no gap inside a day, and a
              small one between days. */}
          <BarChart data={data} barGap={0} barCategoryGap="8%">
            <CartesianGrid strokeDasharray="3 3" />
            {/* A label per bar only while they fit; with more, Recharts shows a spaced-out few. */}
            <XAxis
              dataKey="label"
              tickFormatter={eventsOnly && bucket === "hour" ? (label: string) => label.split(", ").at(-1) ?? label : undefined}
              interval={!eventsOnly && data.length <= 14 ? 0 : "preserveStartEnd"}
              minTickGap={24}
            />
            <YAxis allowDecimals={false} />
            {/* The tooltip shows the quality behind each bar, e.g. "4 (3 complete, 1 incomplete)". */}
            <Tooltip
              formatter={(_value, name, item) => [
                eventsOnly ? _value : name === "Arrivals" ? item.payload.arrivalsSplit : item.payload.departuresSplit,
                name,
              ]}
            />
            <Legend />
            <Bar dataKey="Arrivals" fill="#1d6fb8" />
            <Bar dataKey="Departures" fill="#d98200" />
          </BarChart>
        </ResponsiveContainer>
      )}
    </section>
  );
}
