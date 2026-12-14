import { useMemo } from "react";
import { currentPositions, MAX_AGE_MIN, type LivePosition } from "./live";
import { useRows } from "./useRows";

export function useLive(port: string | null) {
  const result = useRows<LivePosition>(port && "/live?port=" + encodeURIComponent(port));
  return useMemo(() => {
    const { rows, failed } = result;
    const positions = currentPositions(rows ?? [], Date.now());
    const hidden = (rows?.length ?? 0) - positions.length;
    let message = "";
    if (failed) {
      message = positions.length
        ? "Position refresh failed. Showing recent positions from the last update."
        : "Live positions unavailable. Retrying in one minute.";
    } else if (!rows) {
      message = "Loading vessel positions...";
    } else if (!rows.length) {
      message = "No vessel positions reported for this port.";
    } else if (hidden) {
      const label = hidden === 1 ? "vessel position" : "vessel positions";
      message = `${hidden} ${label} hidden (older than ${MAX_AGE_MIN} minutes or invalid).`;
    }
    return { positions, message, warning: failed || hidden > 0 };
  }, [result]);
}
