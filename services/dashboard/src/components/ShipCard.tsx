// The card of the selected ship, on the map: what matters of it in its state, and the way to all the
// rest, the side panel. It says the same as the list, with the same words.

import type { VesselDetail } from "../api.ts";
import { typeName } from "../groups.ts";
import type { EtaState } from "../logic/late.ts";
import { cardFacts, nameOf, type Ship, type Stays } from "../logic/ships.ts";
import { useApi } from "../useApi.ts";

export function ShipCard({ ship, etas, since, onClose, onOpen }: {
  ship: Ship;
  etas: EtaState;
  // The day the visits start, null until they are loaded
  since: string | null;
  // `byKeyboard`: the × was pressed with Enter or Space
  onClose: (byKeyboard: boolean) => void;
  onOpen: () => void;
}) {
  const { v } = ship;
  const detail = useApi<VesselDetail>(v.status === "in_port" ? `/vessels/${v.mmsi}` : null);
  let stays: Stays = "loading";
  if (detail.data) stays = detail.data;
  // The API knows no visit and no profile of this ship: an answer, not a failure
  else if (detail.status === 404) stays = { visits: 0, usual_stay_min: null };
  else if (detail.error) stays = "failed";
  return (
    <section className="float ship-card" aria-label="Selected ship">
      <h2>{nameOf(v)}</h2>
      <p>
        {typeName(v.ship_type)}, MMSI {v.mmsi}
      </p>
      <button type="button" className="close" onClick={(e) => onClose(e.detail === 0)} aria-label="Close the ship card">
        ×
      </button>
      <dl>
        {cardFacts(ship, etas, stays, since).map((fact) => (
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
