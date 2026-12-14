import * as maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre 6 runs its tile work in a separate worker file, loaded by URL. Vite doesn't copy that
// file into the build by itself, so without this the browser gets index.html instead (nginx's
// fallback), the worker fails and the map stays blank. `?url` makes Vite emit it and gives us
// its hashed path.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useRef } from "react";
import { shipCollection, type LivePosition } from "../live";
import type { PortInfo } from "../types";

maplibregl.setWorkerUrl(workerUrl);

// OpenFreeMap: free vector tiles, no API key and no sign-up. Data from OpenStreetMap.
// Attribution is shown by the map itself, keep it. See docs/decisions.md.
const STYLE_URL = "https://tiles.openfreemap.org/styles/liberty";

const ZONES = [
  { key: "approach_zone", color: "#1d6fb8" },
  { key: "anchorage", color: "#d98200" },
  { key: "berth_area", color: "#b3261e" },
] as const;

function zoneCollection(port: PortInfo) {
  return {
    type: "FeatureCollection" as const,
    features: ZONES.map(({ key, color }) => ({
      type: "Feature" as const,
      properties: { zone: key, color },
      geometry: { type: "Polygon" as const, coordinates: [port[key]] },
    })),
  };
}

// One colour per live status (#81); the look is not final.
const STATUS_COLOR = [
  "match",
  ["get", "status"],
  "heading_in", "#1a7f37",
  "waiting_off_port", "#d98200",
  "leaving", "#6e40c9",
  "in_port", "#57606a",
  "#000000",
] as unknown as maplibregl.ExpressionSpecification;

// The map shows the port and its zones, and a dot per live ship near the port (#81).
export function PortMap({ port, ships = [] }: { port: PortInfo; ships?: LivePosition[] }) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);

  // Create the map once, centered on the first port it is given.
  useEffect(() => {
    if (!container.current) return;
    const instance = new maplibregl.Map({
      container: container.current,
      style: STYLE_URL,
      center: [port.center.lon, port.center.lat],
      zoom: 9,
    });
    instance.addControl(new maplibregl.NavigationControl(), "top-right");
    map.current = instance;
    return () => {
      instance.remove();
      map.current = null;
    };
    // The map is created once; the port is read only for the initial center.
  }, []);

  // Move to the selected port and draw its zones.
  useEffect(() => {
    const instance = map.current;
    if (!instance) return;

    const draw = () => {
      instance.flyTo({ center: [port.center.lon, port.center.lat], zoom: 9 });
      const source = instance.getSource("zones") as maplibregl.GeoJSONSource | undefined;
      if (source) {
        source.setData(zoneCollection(port));
        return;
      }
      instance.addSource("zones", { type: "geojson", data: zoneCollection(port) });
      instance.addLayer({
        id: "zones-fill",
        type: "fill",
        source: "zones",
        paint: { "fill-color": ["get", "color"], "fill-opacity": 0.15 },
      });
      instance.addLayer({
        id: "zones-line",
        type: "line",
        source: "zones",
        paint: { "line-color": ["get", "color"], "line-width": 2 },
      });
    };

    if (instance.getSource("zones") || instance.isStyleLoaded()) draw();
    else instance.once("load", draw);
    return () => { instance.off("load", draw); };
  }, [port]);

  // The live ships: one dot each, coloured by status, redrawn when the positions change.
  useEffect(() => {
    const instance = map.current;
    if (!instance) return;

    const draw = () => {
      const data = shipCollection(ships);
      const source = instance.getSource("live") as maplibregl.GeoJSONSource | undefined;
      if (source) {
        source.setData(data);
        return;
      }
      instance.addSource("live", { type: "geojson", data });
      instance.addLayer({
        id: "live-ships",
        type: "circle",
        source: "live",
        paint: {
          "circle-radius": 4,
          "circle-color": STATUS_COLOR,
          "circle-stroke-color": "#ffffff",
          "circle-stroke-width": 1,
        },
      });
    };

    if (instance.getSource("live") || instance.isStyleLoaded()) draw();
    else instance.once("load", draw);
    return () => { instance.off("load", draw); };
  }, [ships]);

  return <div ref={container} className="map" role="region" aria-label={`Map of ${port.name}`} />;
}
