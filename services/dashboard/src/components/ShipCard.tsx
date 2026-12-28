// The card of the selected ship, on the map: what matters of it in its state, and the way to all the
// rest, the side panel. It says the same as the list, with the same words.

import { useEffect, useRef } from "react";
import type { VesselDetail } from "../api.ts";
import { typeName } from "../groups.ts";
import type { EtaState } from "../logic/late.ts";
import { cardFacts, nameOf, type Ship, type Stays } from "../logic/ships.ts";
import { useApi } from "../useApi.ts";

export function ShipCard({ ship, etas, period, byKeyboard, onClose, onOpen }: {
  ship: Ship;
  etas: EtaState;
  // The days the visits cover, null until they are loaded
  period: string | null;
  // Was the ship picked with the keyboard? And was the card closed with it?
  byKeyboard: boolean;
  onClose: (byKeyboard: boolean) => void;
  onOpen: () => void;
}) {
  const { v } = ship;
  const box = useRef<HTMLElement>(null);
  // The card comes dozens of ships after its own in the list: take the keyboard there
  useEffect(() => {
    if (byKeyboard) box.current?.focus();
  }, [byKeyboard, v.mmsi]);
  const detail = useApi<VesselDetail>(v.status === "in_port" ? `/vessels/${v.mmsi}` : null);
  let stays: Stays = "loading";
  if (detail.data) stays = detail.data;
  // The API knows no visit and no profile of this ship: an answer, not a failure
  else if (detail.status === 404) stays = { visits: 0, usual_stay_min: null };
  else if (detail.error) stays = "failed";
  return (
    <section
      ref={box}
      className="float ship-card"
      aria-label={`Selected ship, ${nameOf(v)}`}
      tabIndex={-1}
      onKeyDown={(e) => e.key === "Escape" && onClose(true)}
    >
      <h2>{nameOf(v)}</h2>
      <p>
        {typeName(v.ship_type)}, MMSI {v.mmsi}
      </p>
      <button type="button" className="close" onClick={(e) => onClose(e.detail === 0)} aria-label="Close the ship card">
        ×
      </button>
      <dl>
        {cardFacts(ship, etas, stays, period).map((fact) => (
          <div key={fact.label} className={fact.tone}>
            <dt>{fact.label}</dt>
            <dd>
              {fact.value}
              {fact.note && <span>{fact.note}</span>}
            </dd>
          </div>
        ))}
      </dl>
      <button type="button" className="btn" onClick={onOpen}>
        Open vessel
      </button>
    </section>
  );
}
