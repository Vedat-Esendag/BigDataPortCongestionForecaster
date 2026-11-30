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
  movements: MovementBucket[];
  bucket: Bucket;
  onBucketChange: (bucket: Bucket) => void;
}

export function MovementsChart({ movements, bucket, onBucketChange }: Props) {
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
      {data.length === 0 ? (
        <p className="empty">No movements in this period.</p>
      ) : (
        <ResponsiveContainer width="100%" height={240}>
          <BarChart data={data}>
            <CartesianGrid strokeDasharray="3 3" />
            {/* Every day gets its label; hours are too many, so Recharts picks which to show. */}
            <XAxis dataKey="label" interval={bucket === "day" ? 0 : "preserveStartEnd"} />
            <YAxis allowDecimals={false} />
            {/* The tooltip shows the quality behind each bar, e.g. "4 (3 complete, 1 incomplete)". */}
            <Tooltip
              formatter={(_value, name, item) => [
                name === "Arrivals" ? item.payload.arrivalsSplit : item.payload.departuresSplit,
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
