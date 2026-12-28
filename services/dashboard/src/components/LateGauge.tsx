// How many of the merchant ships coming in are late: a dial, with the same in words beside it.

import { dial, needle, type GaugeText } from "../logic/late.ts";

const { top, arcs } = dial();

// A place on the half circle, from no late ship at its left end to `top` at its right end
function place(late: number, radius: number): string {
  const angle = Math.PI * (1 - late / top);
  return `${(80 + radius * Math.cos(angle)).toFixed(2)} ${(82 - radius * Math.sin(angle)).toFixed(2)}`;
}

function needlePath(late: number): string {
  const at = needle(late);
  const angle = Math.PI * (1 - at / top);
  const [x, y] = [4 * Math.sin(angle), 4 * Math.cos(angle)];
  return `M${place(at, 60)}L${80 + x} ${82 + y}L${80 - x} ${82 - y}Z`;
}

export function LateGauge({ text, late }: { text: GaugeText; late: number }) {
  return (
    <section className={`gauge ${text.level ?? "grey"}`} aria-label="Late ships">
      <svg viewBox="0 0 160 96" width="158" height="95" aria-hidden="true">
        {arcs.map((a) => (
          <path key={a.level} className={`arc ${a.level}`} d={`M${place(a.from, 66)}A66 66 0 0 1 ${place(a.to, 66)}`} />
        ))}
        {text.level && (
          <>
            <path className="needle" d={needlePath(late)} />
            <circle className="needle-hub" cx="80" cy="82" r="6" />
          </>
        )}
      </svg>
      <div>
        <p className="gauge-title">{text.title}</p>
        {text.action && <p className="gauge-action">{text.action}</p>}
        {text.note && <p className="small">{text.note}</p>}
      </div>
    </section>
  );
}
