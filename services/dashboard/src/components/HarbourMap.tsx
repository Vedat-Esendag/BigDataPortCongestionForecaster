import * as maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre runs its tile work in a separate worker file, loaded by URL. Vite does not copy that
// file into the build by itself (the browser would get index.html and the map would stay blank);
// `?url` makes Vite emit it and gives its hashed path.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useRef, useState } from "react";
import type { LiveVessel } from "../api.ts";
import { AMBER, groupColor, kindText, STATUS_COLOR, STATUS_LABEL } from "../groups.ts";
import { aheadPoint, fitPadding } from "../logic/now.ts";
import { clock } from "../time.ts";
import { HARBOUR_ZONE, NORDBY_ZONE, ring } from "../zones.ts";

maplibregl.setWorkerUrl(workerUrl);

// OpenFreeMap: free vector tiles, no key. Positron is a quiet grey base, so the vessels carry
// the colour. The map shows its own attribution (OpenFreeMap, OpenMapTiles, OpenStreetMap).
const STYLE_URL = "https://tiles.openfreemap.org/styles/positron";

export type ColorBy = "group" | "state";

export interface MapFocus {
  mmsi: number;
  // A new number asks for a new fly-to, even to the same vessel
  n: number;
}

interface Props {
  vessels: LiveVessel[];
  colorBy: ColorBy;
  selected: number | null;
  hovered: number | null;
  showZones: boolean;
  showHeading: boolean;
  focus: MapFocus | null;
  fitRequest: number;
  onSelect: (mmsi: number | null) => void;
  onHover: (mmsi: number | null) => void;
}

const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;

function vesselColor(v: LiveVessel, colorBy: ColorBy): string {
  if (colorBy === "state") return STATUS_COLOR[v.status];
  return v.status === "heading_in" ? AMBER : groupColor(v.group);
}

function vesselData(vessels: LiveVessel[], colorBy: ColorBy) {
  return {
    type: "FeatureCollection" as const,
    features: vessels.map((v) => ({
      type: "Feature" as const,
      id: v.mmsi,
      properties: {
        mmsi: v.mmsi,
        color: vesselColor(v, colorBy),
        merchant: v.merchant,
        heading: v.status === "heading_in",
      },
      geometry: { type: "Point" as const, coordinates: [v.lon, v.lat] },
    })),
  };
}

function headingData(vessels: LiveVessel[]) {
  return {
    type: "FeatureCollection" as const,
    features: vessels.flatMap((v) => {
      const end = aheadPoint(v.lat, v.lon, v.sog, v.cog, 10);
      return end
        ? [{
            type: "Feature" as const,
            properties: { heading: v.status === "heading_in" },
            geometry: { type: "LineString" as const, coordinates: [[v.lon, v.lat], end] },
          }]
        : [];
    }),
  };
}

const ZONES = {
  type: "FeatureCollection" as const,
  features: [
    { type: "Feature" as const, properties: { zone: "harbour" }, geometry: { type: "Polygon" as const, coordinates: [ring(HARBOUR_ZONE)] } },
    { type: "Feature" as const, properties: { zone: "nordby" }, geometry: { type: "Polygon" as const, coordinates: [ring(NORDBY_ZONE)] } },
  ],
};

export function harbourBounds(vessels: LiveVessel[]): maplibregl.LngLatBoundsLike {
  const lons = [HARBOUR_ZONE.lonMin, HARBOUR_ZONE.lonMax, ...vessels.map((v) => v.lon)];
  const lats = [HARBOUR_ZONE.latMin, HARBOUR_ZONE.latMax, ...vessels.map((v) => v.lat)];
  return [
    [Math.min(...lons), Math.min(...lats)],
    [Math.max(...lons), Math.max(...lats)],
  ];
}

// The open "Map layers" panel's width, or 0 when it is closed or hidden (narrow screens).
function layersPanelWidth(): number {
  const panel = document.querySelector<HTMLDetailsElement>("details.layers");
  if (!panel || !panel.open || getComputedStyle(panel).display === "none") return 0;
  return panel.offsetWidth;
}

// The map, or null when the browser has no WebGL: MapLibre then throws from its constructor.
function startMap(container: HTMLElement): maplibregl.Map | null {
  try {
    return new maplibregl.Map({
      container,
      style: STYLE_URL,
      bounds: harbourBounds([]),
      fitBoundsOptions: { padding: 40 },
      attributionControl: { compact: true },
      dragRotate: false,
      pitchWithRotate: false,
      // The map sits in a long page: the mouse wheel scrolls the page, and Ctrl + wheel (two
      // fingers on a phone) moves the map. The + and - buttons and the keyboard still zoom.
      cooperativeGestures: true,
    });
  } catch (error) {
    if (error instanceof maplibregl.GPUInitializationError) return null;
    throw error;
  }
}

export function HarbourMap(props: Props) {
  const { vessels, colorBy, selected, hovered, showZones, showHeading, focus, fitRequest, onSelect, onHover } = props;
  const box = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const [ready, setReady] = useState(false);
  const [failed, setFailed] = useState(false);
  const [noWebGL, setNoWebGL] = useState(false);
  const [tip, setTip] = useState<{ x: number; y: number; v: LiveVessel } | null>(null);
  const latest = useRef({ vessels, onSelect, onHover });
  latest.current = { vessels, onSelect, onHover };
  const fitted = useRef(false);

  // Create the map once
  useEffect(() => {
    if (!box.current) return;
    const m = startMap(box.current);
    if (!m) {
      setNoWebGL(true);
      return;
    }
    m.touchZoomRotate.disableRotation();
    // The canvas is what takes keyboard focus (arrow keys pan, + and - zoom): name it
    m.getCanvas().setAttribute("aria-label", "Map of Esbjerg harbour with the vessels. Every vessel is also in the list.");
    m.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
    m.on("error", (e) => {
      // A tile or style that will not load: say so instead of a blank grey box
      if (!m.isStyleLoaded() && String(e.error?.message ?? "").length) setFailed(true);
    });
    m.on("load", () => {
      m.addSource("zones", { type: "geojson", data: ZONES });
      m.addLayer({
        id: "zone-harbour",
        type: "line",
        source: "zones",
        filter: ["==", ["get", "zone"], "harbour"],
        paint: { "line-color": "#1C2A35", "line-width": 1.5, "line-opacity": 0.75 },
      });
      m.addLayer({
        id: "zone-nordby",
        type: "line",
        source: "zones",
        filter: ["==", ["get", "zone"], "nordby"],
        paint: { "line-color": "#4E5B66", "line-width": 1.5, "line-dasharray": [3, 2] },
      });
      m.addSource("heading", { type: "geojson", data: headingData([]) });
      m.addLayer({
        id: "heading",
        type: "line",
        source: "heading",
        layout: { visibility: "none" },
        paint: {
          "line-color": ["case", ["get", "heading"], AMBER, "#4E5B66"],
          "line-width": 2,
          "line-dasharray": [2, 1.5],
        },
      });
      m.addSource("vessels", { type: "geojson", data: vesselData([], "group"), promoteId: "mmsi" });
      m.addLayer({
        id: "pulse",
        type: "circle",
        source: "vessels",
        filter: ["==", ["get", "heading"], true],
        paint: { "circle-color": AMBER, "circle-opacity": 0, "circle-radius": 8 },
      });
      m.addLayer({
        id: "vessels",
        type: "circle",
        source: "vessels",
        paint: {
          "circle-color": ["get", "color"],
          // merchant vessels larger, and all of them larger when zoomed in
          "circle-radius": [
            "interpolate", ["linear"], ["zoom"],
            9, ["case", ["get", "merchant"], 4.5, 3],
            14, ["case", ["get", "merchant"], 9, 6],
          ],
          "circle-stroke-color": [
            "case",
            ["boolean", ["feature-state", "selected"], false], "#1C2A35",
            ["boolean", ["feature-state", "hover"], false], "#1C2A35",
            "#FFFFFF",
          ],
          "circle-stroke-width": [
            "case",
            ["boolean", ["feature-state", "selected"], false], 3,
            ["boolean", ["feature-state", "hover"], false], 2.5,
            1.5,
          ],
        },
      });
      m.on("click", "vessels", (e) => {
        const id = e.features?.[0]?.properties?.mmsi;
        if (id !== undefined) latest.current.onSelect(Number(id));
      });
      m.on("click", (e) => {
        if (!m.queryRenderedFeatures(e.point, { layers: ["vessels"] }).length) latest.current.onSelect(null);
      });
      m.on("mousemove", "vessels", (e) => {
        const id = Number(e.features?.[0]?.properties?.mmsi);
        const v = latest.current.vessels.find((x) => x.mmsi === id);
        m.getCanvas().style.cursor = "pointer";
        latest.current.onHover(id);
        if (v) setTip({ x: e.point.x, y: e.point.y, v });
      });
      m.on("mouseleave", "vessels", () => {
        m.getCanvas().style.cursor = "";
        latest.current.onHover(null);
        setTip(null);
      });
      setReady(true);
    });
    map.current = m;
    // The container gets its height from CSS after the map is made: follow its size
    const resize = new ResizeObserver(() => m.resize());
    resize.observe(box.current);

    // The one motion on the page: a slow pulse around vessels heading in
    let frame = 0;
    const animate = (t: number) => {
      if (m.getLayer("pulse") && !reducedMotion()) {
        const phase = (t % 1800) / 1800;
        m.setPaintProperty("pulse", "circle-radius", 6 + phase * 16);
        m.setPaintProperty("pulse", "circle-opacity", 0.55 * (1 - phase));
      }
      frame = requestAnimationFrame(animate);
    };
    frame = requestAnimationFrame(animate);
    return () => {
      cancelAnimationFrame(frame);
      resize.disconnect();
      m.remove();
      map.current = null;
    };
  }, []);

  // Vessels and heading lines
  useEffect(() => {
    const m = map.current;
    if (!m || !ready) return;
    (m.getSource("vessels") as maplibregl.GeoJSONSource).setData(vesselData(vessels, colorBy));
    (m.getSource("heading") as maplibregl.GeoJSONSource).setData(headingData(vessels));
    if (!fitted.current) {
      fitted.current = true;
      m.resize();
      m.fitBounds(harbourBounds(vessels), { padding: fitPadding(layersPanelWidth(), m.getContainer().clientWidth), duration: 0, maxZoom: 14 });
    }
  }, [vessels, colorBy, ready]);

  // Layer switches
  useEffect(() => {
    const m = map.current;
    if (!m || !ready) return;
    const vis = (on: boolean) => (on ? "visible" : "none");
    m.setLayoutProperty("zone-harbour", "visibility", vis(showZones));
    m.setLayoutProperty("zone-nordby", "visibility", vis(showZones));
    m.setLayoutProperty("heading", "visibility", vis(showHeading));
  }, [showZones, showHeading, ready]);

  // Selection and hover rings (feature state, so the data is not redrawn)
  const marked = useRef<{ selected: number | null; hovered: number | null }>({ selected: null, hovered: null });
  useEffect(() => {
    const m = map.current;
    if (!m || !ready) return;
    const set = (id: number | null, key: "selected" | "hover", on: boolean) => {
      if (id !== null && vessels.some((v) => v.mmsi === id)) m.setFeatureState({ source: "vessels", id }, { [key]: on });
    };
    set(marked.current.selected, "selected", false);
    set(marked.current.hovered, "hover", false);
    set(selected, "selected", true);
    set(hovered, "hover", true);
    marked.current = { selected, hovered };
  }, [selected, hovered, vessels, ready]);

  // Zoom to a vessel
  useEffect(() => {
    const m = map.current;
    const v = focus ? vessels.find((x) => x.mmsi === focus.mmsi) : null;
    if (!m || !v) return;
    m.flyTo({ center: [v.lon, v.lat], zoom: Math.max(m.getZoom(), 14), duration: reducedMotion() ? 0 : 800 });
    // vessels is read, not watched: only a new focus request moves the map
  }, [focus]);

  // Show the whole harbour
  useEffect(() => {
    const m = map.current;
    if (!m || !fitRequest) return;
    m.fitBounds(harbourBounds(latest.current.vessels), {
      padding: fitPadding(layersPanelWidth(), m.getContainer().clientWidth),
      maxZoom: 14,
      duration: reducedMotion() ? 0 : 600,
    });
  }, [fitRequest]);

  if (noWebGL) {
    return (
      <p className="map-missing" role="status">
        The map can't start, because this browser has no WebGL. The list works without it.
      </p>
    );
  }
  return (
    <>
      <div
        ref={box}
        className="map"
        role="region"
        aria-label="Harbour map"
      />
      {failed && (
        <div className="float" style={{ left: 12, top: 12, padding: 12, maxWidth: 360 }} role="status">
          The map tiles could not be loaded (they come from OpenFreeMap over the internet). The list
          still shows every vessel.
        </div>
      )}
      {tip && (
        <div
          className="float"
          style={{ left: Math.min(tip.x + 14, (box.current?.clientWidth ?? 400) - 230), top: tip.y + 14, padding: "8px 10px", width: 220, pointerEvents: "none" }}
          aria-hidden="true"
        >
          <strong className="cond" style={{ fontSize: 16 }}>{tip.v.name ?? `MMSI ${tip.v.mmsi}`}</strong>
          <div className="small">{kindText(tip.v.group, tip.v.ship_type)}</div>
          <div className="small">
            {STATUS_LABEL[tip.v.status]}, position {clock(tip.v.position_ts)}
          </div>
        </div>
      )}
    </>
  );
}
