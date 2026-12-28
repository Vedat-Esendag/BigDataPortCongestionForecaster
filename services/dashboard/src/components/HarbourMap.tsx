import * as maplibregl from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre runs its tile work in a separate worker file, loaded by URL. Vite does not copy that
// file into the build by itself (the browser would get index.html and the map would stay blank);
// `?url` makes Vite emit it and gives its hashed path.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type { LiveVessel } from "../api.ts";
import { STATUS_COLOR } from "../groups.ts";
import type { EtaState } from "../logic/late.ts";
import { fitsAgain, freePlace, isHidden, isMoving, mapLabel, pinText, placeTexts, type Fitted } from "../logic/map.ts";
import type { Ship } from "../logic/ships.ts";
import { HARBOUR_ZONE, ring } from "../zones.ts";

maplibregl.setWorkerUrl(workerUrl);

// OpenFreeMap: free vector tiles, no key. Positron is a quiet grey base, so the ships carry the
// colour. The map shows its own attribution (OpenFreeMap, OpenMapTiles, OpenStreetMap).
const STYLE_URL = "https://tiles.openfreemap.org/styles/positron";

// Free space around the ships when the map fits them: the zoom buttons are at the bottom left, the
// weather note at the bottom right
const FIT_PADDING = { top: 40, right: 40, bottom: 130, left: 72 };

const ZONE = { type: "Polygon" as const, coordinates: [ring(HARBOUR_ZONE)] };

function harbourBounds(ships: LiveVessel[]): maplibregl.LngLatBoundsLike {
  const lons = [HARBOUR_ZONE.lonMin, HARBOUR_ZONE.lonMax, ...ships.map((v) => v.lon)];
  const lats = [HARBOUR_ZONE.latMin, HARBOUR_ZONE.latMax, ...ships.map((v) => v.lat)];
  return [
    [Math.min(...lons), Math.min(...lats)],
    [Math.max(...lons), Math.max(...lats)],
  ];
}

// The map, or null when the browser has no WebGL: MapLibre then throws from its constructor.
function startMap(container: HTMLElement): maplibregl.Map | null {
  try {
    return new maplibregl.Map({
      container,
      style: STYLE_URL,
      bounds: harbourBounds([]),
      fitBoundsOptions: { padding: FIT_PADDING },
      attributionControl: false,
      // North stays up: the arrows of the ships point in their real course
      dragRotate: false,
      pitchWithRotate: false,
      touchPitch: false,
      // The map sits in a long page: the mouse wheel scrolls the page, and Ctrl + wheel (two
      // fingers on a phone) moves the map. The + and - buttons and the keyboard still zoom.
      cooperativeGestures: true,
    });
  } catch (error) {
    if (error instanceof maplibregl.GPUInitializationError) return null;
    throw error;
  }
}

interface Props {
  // The ships to draw: the ones the list shows
  ships: Ship[];
  etas: EtaState;
  // The replayed run (null: live) and all its ships, null while they load. The map fits these,
  // whatever the filters show.
  run: string | null;
  all: LiveVessel[] | null;
  selected: number | null;
  hovered: number | null;
  onSelect: (mmsi: number | null) => void;
  onHover: (mmsi: number | null) => void;
}

export function HarbourMap({ ships, etas, run, all, selected, hovered, onSelect, onHover }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const [map, setMap] = useState<maplibregl.Map | null>(null);
  // A new object each time the map comes to rest, also at the same zoom: the texts then find a place
  const [{ zoom }, setView] = useState({ zoom: 0 });
  const [noTiles, setNoTiles] = useState(false);
  const [noWebGL, setNoWebGL] = useState(false);
  const fitted = useRef<Fitted | null>(null);
  const texts = useRef(new Map<number, HTMLElement>());
  const select = useRef(onSelect);
  select.current = onSelect;

  // Create the map once
  useEffect(() => {
    if (!box.current) return;
    const m = startMap(box.current);
    if (!m) {
      setNoWebGL(true);
      return;
    }
    m.touchZoomRotate.disableRotation();
    m.keyboard.disableRotation();
    m.addControl(new maplibregl.AttributionControl({ compact: false }), "bottom-left");
    // The style or its tiles will not load: say so instead of a blank grey box, until one does
    m.on("error", () => setNoTiles(true));
    m.on("sourcedata", (e) => {
      if (e.tile && e.sourceId !== "zone") setNoTiles(false);
    });
    m.on("load", () => {
      m.addSource("zone", { type: "geojson", data: ZONE });
      m.addLayer({
        id: "zone",
        type: "line",
        source: "zone",
        paint: { "line-color": STATUS_COLOR.in_port, "line-width": 1.5, "line-dasharray": [3, 2] },
      });
    });
    m.on("moveend", () => setView({ zoom: m.getZoom() }));
    m.on("click", (e) => {
      const target = e.originalEvent.target;
      if (!(target instanceof Element && target.closest(".pin"))) select.current(null);
    });
    // The container gets its height from CSS after the map is made: follow its size
    const resize = new ResizeObserver(() => m.resize());
    resize.observe(box.current);
    setMap(m);
    return () => {
      resize.disconnect();
      m.remove();
      setMap(null);
    };
  }, []);

  // The canvas is what takes keyboard focus (arrow keys pan, + and - zoom): name it
  useEffect(() => {
    map?.getCanvas().setAttribute("aria-label", mapLabel(ships.length));
  }, [map, ships.length]);

  const fit = (animate: boolean) => {
    if (!map) return;
    map.resize();
    map.fitBounds(harbourBounds(all ?? []), { padding: FIT_PADDING, maxZoom: 14, animate });
  };

  useEffect(() => {
    if (!map) return;
    const again = fitsAgain(fitted.current, run, all);
    if (again || fitted.current?.run !== run) fitted.current = { run, ships: all && all.length > 0 };
    if (again) fit(false);
  }, [map, run, all]);

  // On the screen, in pixels from the map's top left corner: a ship, the size of the map, and what
  // lies over it (the buttons, the weather note, the card, the credits)
  const at = (s: Ship) => map!.project([s.v.lon, s.v.lat]);
  const screen = (el: HTMLElement) => {
    const { left, top, width, height } = el.getBoundingClientRect();
    const over = [...(el.closest(".map-wrap")?.querySelectorAll(".float, .maplibregl-ctrl-attrib") ?? [])].map((f) => {
      const r = f.getBoundingClientRect();
      return { left: r.left - left, top: r.top - top, right: r.right - left, bottom: r.bottom - top };
    });
    return { size: { width, height }, over };
  };

  // A selected ship that is out of view, or behind its card, comes to a free place
  useEffect(() => {
    const s = ships.find(({ v }) => v.mmsi === selected);
    if (!map || !s) return;
    const show = () => {
      if (!box.current) return;
      const { size, over } = screen(box.current);
      if (!isHidden(at(s), size, over)) return;
      const { x, y } = freePlace(size, over);
      map.easeTo({ center: [s.v.lon, s.v.lat], offset: [x - size.width / 2, y - size.height / 2] });
    };
    // Is the map on its way somewhere? What is in view is known when it is there
    if (!map.isMoving()) return show();
    map.once("moveend", show);
    return () => {
      map.off("moveend", show);
    };
    // the ships are read, not watched: only another selection moves the map
  }, [map, selected]);

  // Each text beside its ship where it can be read, after every drawing
  useLayoutEffect(() => {
    if (!map || !box.current || map.isMoving()) return;
    const { size, over } = screen(box.current);
    const named = ships.filter((s) => texts.current.has(s.v.mmsi));
    const places = placeTexts(
      named.map((s) => {
        const { offsetWidth: width, offsetHeight: height } = texts.current.get(s.v.mmsi)!;
        return { ...at(s), width, height, extra: !pinText(s, false, zoom, etas) };
      }),
      ships.map(at),
      size,
      over,
    );
    named.forEach((s, i) => {
      texts.current.get(s.v.mmsi)!.style.translate = `${places[i].x}px ${places[i].y}px`;
    });
  });

  if (noWebGL) {
    return (
      <p className="map-box map-missing" role="status">
        The map can't start, because this browser has no WebGL. The list works without it.
      </p>
    );
  }
  return (
    <div className="map-box">
      <div ref={box} className="map" role="region" aria-label="Harbour map" />
      {map && ships.map((s) => {
        const marked = s.v.mmsi === selected || s.v.mmsi === hovered;
        return (
          <Pin
            key={s.v.mmsi}
            map={map}
            v={s.v}
            text={pinText(s, marked, zoom, etas)}
            texts={texts.current}
            marked={marked}
            selected={s.v.mmsi === selected}
            onSelect={onSelect}
            onHover={onHover}
          />
        );
      })}
      {noTiles && (
        <p className="float map-note" role="status">
          The background of the map could not be loaded: it comes from OpenFreeMap over the internet.
          The ships are still in their right place.
        </p>
      )}
      <div className="float map-buttons">
        <button type="button" aria-label="Zoom in" onClick={() => map?.zoomIn()}>
          +
        </button>
        <button type="button" aria-label="Zoom out" onClick={() => map?.zoomOut()}>
          −
        </button>
        <button type="button" aria-label="Reset the map" onClick={() => fit(true)}>
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
            <path d="M4 9V4h5M20 9V4h-5M4 15v5h5M20 15v5h-5" />
          </svg>
        </button>
      </div>
    </div>
  );
}

// One ship on the map. The keyboard and screen readers have it in the list.
function Pin({ map, v, text, texts, marked, selected, onSelect, onHover }: {
  map: maplibregl.Map;
  v: LiveVessel;
  text: string | null;
  // where the map finds the elements of the texts, by ship
  texts: Map<number, HTMLElement>;
  marked: boolean;
  selected: boolean;
  onSelect: (mmsi: number) => void;
  onHover: (mmsi: number | null) => void;
}) {
  const [marker] = useState(() => {
    const element = document.createElement("div");
    element.setAttribute("aria-hidden", "true");
    return new maplibregl.Marker({ element }).setLngLat([v.lon, v.lat]);
  });
  useLayoutEffect(() => {
    marker.addTo(map);
    return () => {
      marker.remove();
    };
  }, [map, marker]);
  useLayoutEffect(() => {
    marker.setLngLat([v.lon, v.lat]);
  }, [marker, v.lon, v.lat]);
  // Moving ships lie over the parked ones, and the marked ship over all of them
  useLayoutEffect(() => {
    marker.getElement().style.zIndex = marked ? "3" : v.status === "in_port" ? "1" : "2";
  }, [marker, marked, v.status]);

  const color = STATUS_COLOR[v.status];
  return createPortal(
    <div
      className={`pin${v.merchant ? " merchant" : ""}${selected ? " selected" : ""}`}
      onClick={() => onSelect(v.mmsi)}
      onMouseEnter={() => onHover(v.mmsi)}
      onMouseLeave={() => onHover(null)}
    >
      {isMoving(v) ? (
        <svg viewBox="0 0 24 24" style={{ transform: `rotate(${v.cog}deg)` }}>
          <path d="M12 2 19 21 12 17 5 21z" fill={color} />
        </svg>
      ) : (
        <span className="still" style={{ background: color }} />
      )}
      {text && (
        <span
          className="pin-text"
          ref={(element) => {
            texts.set(v.mmsi, element!);
            return () => {
              texts.delete(v.mmsi);
            };
          }}
        >
          {text}
        </span>
      )}
    </div>,
    marker.getElement(),
  );
}
