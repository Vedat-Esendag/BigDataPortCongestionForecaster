import { blocks, clock, largest, spans } from "../format";
import type { WeatherHour, WeatherLimits } from "../types";

// Six-hour blocks: eight columns for 48 hours, still readable in the side column.
const BLOCK_H = 6;

// "Wed" over "10h": two short lines keep the columns narrow.
const blockStart = (iso: string) => {
  const d = new Date(iso);
  const day = d.toLocaleString([], { weekday: "short", timeZone: "UTC" });
  return (
    <>
      {day}
      <br />
      {String(d.getUTCHours()).padStart(2, "0")}h
    </>
  );
};

interface Props {
  hours: WeatherHour[];
  limits: WeatherLimits | null;
  issuedAt: string | null;
}

// The next 48 hours of Open-Meteo's forecast next to the arrivals: the hours that reach a limit
// in words, and the strongest gust and highest waves per block of hours.
export function WeatherOutlook({ hours, limits, issuedAt }: Props) {
  if (hours.length === 0) return null;
  const gusty = spans(hours, (h) => h.gust_over);
  const rough = spans(hours, (h) => h.wave_over);
  // An hour without a value has no flag: it was never checked, so it can't count as calm.
  const noGust = hours.filter((h) => h.wind_gust_kn === null).length;
  const noWave = hours.filter((h) => h.wave_height_m === null).length;
  const groups = blocks(hours, BLOCK_H);
  return (
    <div className="weather">
      <h3>
        Weather next {hours.length} h{" "}
        <span className="weather-note">(Open-Meteo, issued {clock(issuedAt)} UTC)</span>
      </h3>
      {limits && (
        <ul className="weather-warnings">
          {gusty.map((s) => (
            <li key={`g${s.start}`}>
              Gusts of {limits.gust_kn} kn or more: {clock(s.start)} – {clock(s.end)}
            </li>
          ))}
          {rough.map((s) => (
            <li key={`w${s.start}`}>
              Waves of {limits.wave_m} m or more: {clock(s.start)} – {clock(s.end)}
            </li>
          ))}
          {noGust > 0 && (
            <li>
              No gust forecast for {noGust} of {hours.length} hours.
            </li>
          )}
          {noWave > 0 && (
            <li>
              No wave forecast for {noWave} of {hours.length} hours.
            </li>
          )}
          {gusty.length === 0 && rough.length === 0 && noGust === 0 && noWave === 0 && (
            <li>
              No hour reaches the limits ({limits.gust_kn} kn gusts, {limits.wave_m} m waves).
            </li>
          )}
        </ul>
      )}
      <div className="table-scroll">
        <table>
          <thead>
            <tr>
              <th scope="col">UTC</th>
              {groups.map((g) => (
                <th key={g[0].hour} scope="col">
                  {blockStart(g[0].hour)}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            <tr>
              <th scope="row" title="Strongest gust in the block">
                Gusts (kn)
              </th>
              {groups.map((g) => {
                const gust = largest(g.map((h) => h.wind_gust_kn));
                return (
                  <td key={g[0].hour} className={g.some((h) => h.gust_over) ? "over" : undefined}>
                    {gust === null ? "–" : gust.toFixed(0)}
                  </td>
                );
              })}
            </tr>
            <tr>
              <th scope="row" title="Highest waves in the block (significant wave height)">
                Waves (m)
              </th>
              {groups.map((g) => {
                const wave = largest(g.map((h) => h.wave_height_m));
                return (
                  <td key={g[0].hour} className={g.some((h) => h.wave_over) ? "over" : undefined}>
                    {wave === null ? "–" : wave.toFixed(1)}
                  </td>
                );
              })}
            </tr>
          </tbody>
        </table>
      </div>
      {limits && (
        <p className="weather-note">
          Limits are typical values: cranes stop around {limits.gust_kn} kn gusts, crew boats to
          the wind farms around {limits.wave_m} m waves.
        </p>
      )}
    </div>
  );
}
