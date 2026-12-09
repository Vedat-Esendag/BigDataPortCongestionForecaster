import { expected, percent } from "../format";
import type { PortForecast } from "../types";

// Times in UTC, like the rest of the dashboard.
const clock = (iso: string | null) =>
  iso
    ? new Date(iso).toLocaleString([], {
        day: "numeric",
        month: "short",
        hour: "2-digit",
        minute: "2-digit",
        timeZone: "UTC",
      })
    : "–";

// Ships below this chance of arriving within 24 h are left out of the list: most ships in view
// sail past, and the planner needs the ones that come.
const MIN_CHANCE = 0.1;

interface Props {
  forecast: PortForecast;
  merchantOnly: boolean;
}

export function ForecastPanel({ forecast, merchantOnly }: Props) {
  const large = merchantOnly;
  const ships = forecast.ships.filter(
    (s) => (s.p_arrive_24h ?? 0) >= MIN_CHANCE && (!merchantOnly || s.large),
  );
  return (
    <section aria-labelledby="forecast-heading">
      <div className="section-head">
        <h2 id="forecast-heading">Next 24 hours (from {clock(forecast.forecast_ts)} UTC)</h2>
      </div>
      <table className="forecast-totals">
        <thead>
          <tr>
            <th></th>
            {forecast.horizons.map((h) => (
              <th key={h.horizon_h}>next {h.horizon_h} h</th>
            ))}
          </tr>
        </thead>
        <tbody>
          <tr>
            <th scope="row">Arrivals expected</th>
            {forecast.horizons.map((h) => (
              <td key={h.horizon_h}>{expected(large ? h.large_arrivals : h.arrivals)}</td>
            ))}
          </tr>
          <tr>
            <th scope="row">
              In port then (now {large ? forecast.large_in_port_now : forecast.in_port_now})
            </th>
            {forecast.horizons.map((h) => (
              <td key={h.horizon_h}>{expected(large ? h.large_in_port : h.in_port)}</td>
            ))}
          </tr>
        </tbody>
      </table>
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              <th>Ship</th>
              <th>Type</th>
              <th>Distance</th>
              <th>Says</th>
              <th title="Chance of arriving within 6 hours">6 h</th>
              <th title="Chance of arriving within 24 hours">24 h</th>
              <th title="If it comes; the range holds 70 % of arrivals">ETA (range)</th>
            </tr>
          </thead>
          <tbody>
            {ships.map((s) => (
              <tr key={s.mmsi}>
                <td title={String(s.mmsi)}>{s.name ?? s.mmsi}</td>
                <td>{s.ship_type ?? "–"}</td>
                <td>{s.distance_nm === null ? "–" : `${s.distance_nm.toFixed(0)} nm`}</td>
                <td>{s.destination ?? "–"}</td>
                <td>{percent(s.p_arrive_6h)}</td>
                <td>{percent(s.p_arrive_24h)}</td>
                <td title={`${clock(s.eta_lower)} – ${clock(s.eta_upper)}`}>{clock(s.eta)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {ships.length === 0 && <p>No ship in view is likely to arrive in the next 24 hours.</p>}
      </div>
    </section>
  );
}
