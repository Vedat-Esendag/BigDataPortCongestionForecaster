// The ETA runs to look at: a button for each earlier run worth replaying, then "Latest".

import type { ReactNode } from "react";
import type { RunInfo } from "../api.ts";
import { comingIn, replayRuns, type Place } from "../logic/now.ts";
import { clock, day, dayClock } from "../time.ts";
import type { ApiState } from "../useApi.ts";
import { Failed, Loading } from "./State.tsx";

export function RunButtons({ runs, list, place, onShow }: {
  // Every run the page knows, newest first, and the request for the long list of them
  runs: RunInfo[]; list: ApiState<RunInfo[]>; place: Place; onShow: (run: string | null) => void;
}) {
  const latest = comingIn(runs[0] ?? null);
  const shown = place.kind === "replay" ? Date.parse(place.run) : null;
  return (
    <div className="runs">
      <p id="runs-h" className="small">
        ETA runs. The number is how many ships coming in had an ETA.
      </p>
      {list.data ? (
        <div className="run-line">
          <div role="group" aria-labelledby="runs-h">
            {replayRuns(runs).map((r) => (
              <RunButton
                key={r.scored_at}
                name={`${dayClock(r.scored_at)}, ${r.heading_in} coming in with an ETA`}
                pressed={Date.parse(r.scored_at) === shown}
                onClick={() => onShow(r.scored_at)}
              >
                <strong>{r.heading_in}</strong>
                <span>{clock(r.scored_at)}</span>
                <span>{day(r.scored_at)}</span>
              </RunButton>
            ))}
            <RunButton name={latest === null ? "Latest" : `Latest, ${latest} coming in with an ETA`} pressed={place.kind === "live"} onClick={() => onShow(null)}>
              <strong>{latest ?? "–"}</strong>
              <span>Latest</span>
            </RunButton>
          </div>
        </div>
      ) : list.error ? (
        <Failed title="The run buttons could not be loaded" error={list.error} retry={list.retry} />
      ) : (
        <Loading what="the runs" />
      )}
    </div>
  );
}

function RunButton({ name, pressed, onClick, children }: { name: string; pressed: boolean; onClick: () => void; children: ReactNode }) {
  return (
    <button type="button" className="run" aria-label={name} aria-pressed={pressed} onClick={onClick}>
      {children}
    </button>
  );
}
