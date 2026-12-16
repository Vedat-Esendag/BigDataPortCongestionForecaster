import { useId } from "react";

// A bar chart in plain SVG. Every bar can be selected with the mouse or the keyboard (Tab, then
// Enter or Space); the chart has a text summary for screen readers and a table behind
// "Show data". Bars can stack two parts (for example clean and interrupted approaches).

export interface Bar {
  label: string;
  value: number;
  // An optional second part, stacked on top, with its own colour
  extra?: number;
  // The text under the bar; empty to skip it (dense charts label every few bars)
  tick?: string;
  color?: string;
  title?: string;
  selected?: boolean;
}

interface Props {
  bars: Bar[];
  summary: string;
  valueLabel: string;
  extraLabel?: string;
  color?: string;
  extraColor?: string;
  height?: number;
  onPick?: (index: number) => void;
  format?: (v: number) => string;
}

export function BarChart({
  bars,
  summary,
  valueLabel,
  extraLabel,
  color = "#2B6A93",
  extraColor = "#E39B00",
  height = 160,
  onPick,
  format = (v) => String(Math.round(v * 10) / 10),
}: Props) {
  const id = useId();
  const max = Math.max(1, ...bars.map((b) => b.value + (b.extra ?? 0)));
  const width = 1000;
  const top = 16;
  const bottom = 2;
  const plot = height - top - bottom;
  const step = width / Math.max(1, bars.length);
  const bw = Math.max(2, step * 0.72);
  return (
    <figure style={{ margin: 0 }}>
      <svg
        className="chart"
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        role="group"
        aria-labelledby={`${id}-s`}
        style={{ height }}
      >
        <desc id={`${id}-s`}>{summary}</desc>
        <line x1={0} x2={width} y1={top + plot} y2={top + plot} stroke="#1C2A35" strokeWidth={1} vectorEffect="non-scaling-stroke" />
        {bars.map((b, i) => {
          const h1 = (b.value / max) * plot;
          const h2 = ((b.extra ?? 0) / max) * plot;
          const x = i * step + (step - bw) / 2;
          const text = `${b.label}: ${format(b.value)} ${valueLabel}${b.extra ? `, ${format(b.extra)} ${extraLabel}` : ""}`;
          return (
            <g key={i}>
              <rect
                className={onPick ? "bar" : undefined}
                x={x}
                y={top + plot - h1 - h2}
                width={bw}
                height={Math.max(h1 + h2, 0.0001)}
                fill="transparent"
                tabIndex={onPick ? 0 : -1}
                role={onPick ? "button" : undefined}
                aria-label={text}
                aria-pressed={onPick ? Boolean(b.selected) : undefined}
                onClick={onPick ? () => onPick(i) : undefined}
                onKeyDown={
                  onPick
                    ? (e) => {
                        if (e.key === "Enter" || e.key === " ") {
                          e.preventDefault();
                          onPick(i);
                        }
                      }
                    : undefined
                }
              >
                <title>{b.title ?? text}</title>
              </rect>
              <rect x={x} y={top + plot - h1} width={bw} height={h1} fill={b.color ?? color} opacity={b.selected === false ? 0.45 : 1} pointerEvents="none" />
              {h2 > 0 && <rect x={x} y={top + plot - h1 - h2} width={bw} height={h2} fill={extraColor} pointerEvents="none" />}
            </g>
          );
        })}
      </svg>
      <div className="ticks" aria-hidden="true">
        {bars.map((b, i) =>
          b.tick ? (
            <span key={i} style={{ left: `${((i + 0.5) / bars.length) * 100}%` }}>
              {b.tick}
            </span>
          ) : null,
        )}
      </div>
      <details className="show-data">
        <summary>Show data</summary>
        <table>
          <thead>
            <tr>
              <th>Bar</th>
              <th className="num">{valueLabel}</th>
              {extraLabel && <th className="num">{extraLabel}</th>}
            </tr>
          </thead>
          <tbody>
            {bars.map((b, i) => (
              <tr key={i}>
                <td>{b.label}</td>
                <td className="num">{format(b.value)}</td>
                {extraLabel && <td className="num">{format(b.extra ?? 0)}</td>}
              </tr>
            ))}
          </tbody>
        </table>
      </details>
    </figure>
  );
}
