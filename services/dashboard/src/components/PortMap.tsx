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

const boundaries = [
  {
    key: "scoring_zone", color: "#7042ae", dashed: false,
    label: "Vessel counting area",
    description: "Ships reporting inside this rectangle count toward harbour occupancy, even if they are moving or waiting.",
  },
  {
    key: "sea_limit", color: "#004559", dashed: true,
    label: "Published sea limit",
    description: "The port authority defines this seaward boundary. It differs from the rectangle used to count ships.",
  },
] as const;

const statuses = {
  in_port: { color: "#364c61", label: "In port" },
  heading_in: { color: "#087735", label: "Inbound" },
  waiting_off_port: { color: "#c16b00", label: "Waiting offshore" },
  leaving: { color: "#ad3548", label: "Outbound" },
} satisfies Record<LivePosition["status"], { color: string; label: string }>;

const STATUS_COLOR: maplibregl.ExpressionSpecification = [
  "match", ["get", "status"],
  "heading_in", statuses.heading_in.color,
  "waiting_off_port", statuses.waiting_off_port.color,
  "leaving", statuses.leaving.color,
  statuses.in_port.color,
];

function Legend({ port }: { port: PortInfo }) {
  return <section className="zones" aria-label="Map legend">
    <h2>Map legend</h2>
    {boundaries.map(({ key, color, dashed, label, description }) =>
      (port[key]?.length ?? 0) >= 2 && (
        <div className="boundary-key" key={key}>
          <span aria-hidden="true" style={{ borderColor: color, borderTopStyle: dashed ? "dashed" : "solid" }} />
          <div>
            <strong>{label}</strong>
            <p>{description}</p>
          </div>
        </div>
      ))}
    <ul className="ship-key" aria-label="Vessel positions">
      {Object.values(statuses).map(({ label, color }) =>
        <li key={label}><span aria-hidden="true" style={{ backgroundColor: color }} />{label}</li>)}
    </ul>
    <details>
      <summary>Sources and limits</summary>
      {port.zone_issues?.map(issue => <p key={issue}>{issue}</p>)}
      <p>Dots show the last reported positions from the past 30 minutes. Use the quay plan to check berth locations.</p>
      {port.id === "dkebj" && <p>
        <a href="https://portesbjerg.dk/downloads/Ordensreglement-for-Esbjerg-Havn_2023-03-28-113717_mlac.pdf#page=2" target="_blank" rel="noreferrer">Port regulations</a>
        {" / "}<a href="https://portesbjerg.dk/downloads/Pullertplan-2026-UTM-Oversigt-Pullertplan.pdf" target="_blank" rel="noreferrer">2026 quay plan</a>
      </p>}
    </details>
  </section>;
}

// The map shows the port and its zones, and a dot per live ship near the port (#81).
export function PortMap({ port, ships = [] }: { port: PortInfo; ships?: LivePosition[] }) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);

  // A new port remounts this component. Polling should never reset the user's zoom.
  useEffect(() => {
    if (!container.current) return;
    const instance = new maplibregl.Map({
      container: container.current,
      style: STYLE_URL,
      center: [port.center.lon, port.center.lat],
      zoom: 11,
    });
    instance.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
    map.current = instance;
    const points = boundaries.flatMap(({ key }) => port[key] ?? []);
    if (points.length >= 2) {
      const bounds = new maplibregl.LngLatBounds();
      for (const [lon, lat] of points) bounds.extend([lon, lat]);
      instance.fitBounds(bounds, { padding: 48, maxZoom: 12, duration: 0 });
    }
    instance.once("load", () => {
      for (const layer of instance.getStyle().layers) {
        if (layer.type === "symbol" && /poi|road|highway|transit|airport|housenumber/i.test(layer.id)) {
          instance.setLayoutProperty(layer.id, "visibility", "none");
        }
      }
      for (const { key, color, dashed } of boundaries) {
        const coordinates = port[key];
        if (!coordinates || coordinates.length < 2) continue;
        instance.addSource(key, {
          type: "geojson",
          data: { type: "Feature", properties: {}, geometry: { type: "LineString", coordinates } },
        });
        instance.addLayer({
          id: key, type: "line", source: key,
          paint: {
            "line-color": color, "line-width": dashed ? 3 : 2,
            ...(dashed ? { "line-dasharray": [3, 2] } : {}),
          },
        });
      }
    });
    return () => {
      instance.remove();
      map.current = null;
    };
  }, []);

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

  return <div className="harbour-map">
    <div ref={container} className="map" role="region" aria-label={`Map of ${port.name}`} />
    <Legend port={port} />
  </div>;
}
