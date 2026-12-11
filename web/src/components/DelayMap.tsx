import "maplibre-gl/dist/maplibre-gl.css";
import "./map.css";

import maplibregl, { type GeoJSONSource, type Map as MapLibre } from "maplibre-gl";
import { useEffect, useRef } from "react";

import type { Hotspot, Incident, IncidentDetail, JourneyStop } from "../api";
import { placeName } from "../format";
import { rippleFrame, type Timeline } from "../ripple";

// OpenFreeMap: open-source vector tiles, no API key. Its style carries no attribution, but the
// OpenStreetMap data licence (ODbL) requires one, so it is added here.
const STYLE = "https://tiles.openfreemap.org/styles/dark";
const ATTRIBUTION = "© OpenStreetMap contributors · OpenMapTiles · OpenFreeMap";
const GB_BOUNDS: [[number, number], [number, number]] = [[-6.6, 49.8], [1.9, 58.8]];
const EMPTY = { type: "FeatureCollection" as const, features: [] };
// Lateness where a train's arc lands, on the dark map: blue under 5 min, amber to 24, orange-red.
const LATE_COLOUR = ["step", ["get", "late"], "#60a5fa", 5, "#fbbf24", 25, "#f97316"] as unknown as string;

/** One train's journey: the route coloured by lateness, up to the passenger's station. */
export interface Route {
  stops: JourneyStop[];
  until?: number; // stop seq: after it the route is drawn faint
}

function routeFeatures(route: Route | null | undefined) {
  const mapped = (route?.stops ?? []).filter((s) => s.on_map && s.latitude !== null && s.longitude !== null);
  const point = (s: JourneyStop): [number, number] => [s.longitude!, s.latitude!];
  const after = (s: JourneyStop) => route?.until !== undefined && s.seq > route.until;
  return {
    line: {
      type: "FeatureCollection" as const,
      features: mapped.slice(1).map((s, i) => ({
        type: "Feature" as const,
        geometry: { type: "LineString" as const, coordinates: [point(mapped[i]), point(s)] },
        properties: { late: s.delay_min, after: after(s) },
      })),
    },
    stops: {
      type: "FeatureCollection" as const,
      features: mapped
        .filter((s, i) => s.public !== null || i === 0 || i === mapped.length - 1)
        .map((s) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: point(s) },
          properties: { label: placeName(s.name), chosen: s.seq === route?.until, after: after(s) },
        })),
    },
    losses: {
      type: "FeatureCollection" as const,
      features: mapped
        .filter((s) => s.gained_min > 0)
        .map((s) => ({
          type: "Feature" as const,
          geometry: { type: "Point" as const, coordinates: point(s) },
          properties: { radius: Math.min(14, 5 + s.gained_min / 2), label: `+${s.gained_min}`, after: after(s) },
        })),
    },
  };
}

export interface Replay {
  detail: IncidentDetail;
  timeline: Timeline;
  elapsed: number;
}

type Metric = "delay_min" | "late_start_min";

function hotspotFeatures(hotspots: Hotspot[], metric: Metric) {
  const mapped = hotspots.filter((h) => h.on_map && h.latitude !== null && h.longitude !== null);
  const max = Math.max(1, ...mapped.map((h) => h[metric]));
  return {
    type: "FeatureCollection" as const,
    features: mapped.map((h) => ({
      type: "Feature" as const,
      geometry: { type: "Point" as const, coordinates: [h.longitude!, h.latitude!] },
      properties: {
        stanox: h.stanox,
        label: h.rank <= 8 ? placeName(h.name) : "",
        value: h[metric],
        radius: 3 + 25 * Math.sqrt(h[metric] / max), // area grows with the value
      },
    })),
  };
}

function incidentFeatures(incidents: Incident[]) {
  return {
    type: "FeatureCollection" as const,
    features: incidents
      .filter((i) => i.on_map && i.latitude !== null && i.longitude !== null)
      .map((i) => ({
        type: "Feature" as const,
        geometry: { type: "Point" as const, coordinates: [i.longitude!, i.latitude!] },
        properties: { stanox: i.stanox, minutes: i.reactionary_delay_min },
      })),
  };
}

/** The UK map of where delay was created. `compact` = a small, non-interactive preview. */
export function DelayMap({
  hotspots,
  incidents = [],
  metric = "delay_min",
  compact = false,
  selected,
  onSelect,
  replay,
  route,
}: {
  hotspots: Hotspot[];
  incidents?: Incident[];
  metric?: Metric;
  compact?: boolean;
  selected?: string;
  onSelect?: (stanox: string) => void;
  replay?: Replay | null;
  route?: Route | null;
}) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibre | null>(null);
  const ready = useRef(false);
  const latest = useRef({ hotspots, incidents, metric, selected, replay, route });
  latest.current = { hotspots, incidents, metric, selected, replay, route };
  const onSelectRef = useRef(onSelect);
  onSelectRef.current = onSelect;

  useEffect(() => {
    if (!container.current) return;
    const m = new maplibregl.Map({
      container: container.current,
      style: STYLE,
      bounds: GB_BOUNDS,
      fitBoundsOptions: { padding: compact ? 8 : 24 },
      interactive: !compact,
      attributionControl: { compact: true, customAttribution: ATTRIBUTION },
    });
    map.current = m;
    m.on("load", () => {
      m.addSource("hotspots", { type: "geojson", data: hotspotFeatures([], "delay_min") });
      m.addSource("incidents", { type: "geojson", data: incidentFeatures([]) });
      for (const id of ["replay-arcs", "replay-landings", "replay-pulses", "replay-core", "route-line", "route-stops", "route-losses"]) {
        m.addSource(id, { type: "geojson", data: EMPTY });
      }
      m.addLayer({
        id: "incident-rings",
        type: "circle",
        source: "incidents",
        paint: { "circle-radius": 30, "circle-color": "rgba(0,0,0,0)", "circle-stroke-color": "#fb923c", "circle-stroke-width": 1.5, "circle-stroke-opacity": 0.8 },
      });
      m.addLayer({
        id: "hotspot-circles",
        type: "circle",
        source: "hotspots",
        paint: {
          "circle-radius": compact ? ["*", 0.55, ["get", "radius"]] : ["get", "radius"],
          "circle-color": "#f59e0b",
          "circle-opacity": 0.55,
          "circle-stroke-color": ["case", ["==", ["get", "stanox"], latest.current.selected ?? ""], "#ffffff", "#fbbf24"],
          "circle-stroke-width": ["case", ["==", ["get", "stanox"], latest.current.selected ?? ""], 2.5, 1],
        },
      });
      if (!compact) {
        m.addLayer({
          id: "hotspot-labels",
          type: "symbol",
          source: "hotspots",
          layout: { "text-field": ["get", "label"], "text-size": 12, "text-offset": [0, 1.6], "text-font": ["Noto Sans Regular"] },
          paint: { "text-color": "#e7edf3", "text-halo-color": "#0f1b26", "text-halo-width": 1.5 },
        });
        m.on("click", "hotspot-circles", (e) => {
          const stanox = e.features?.[0]?.properties?.stanox;
          if (stanox && onSelectRef.current) onSelectRef.current(String(stanox));
        });
        m.on("mouseenter", "hotspot-circles", () => (m.getCanvas().style.cursor = "pointer"));
        m.on("mouseleave", "hotspot-circles", () => (m.getCanvas().style.cursor = ""));
      }
      // The replay, above everything: arcs to where each delayed train got to, their landing
      // points, the rings as each train loses time, and the incident growing at the centre.
      m.addLayer({
        id: "replay-arcs",
        type: "line",
        source: "replay-arcs",
        layout: { "line-cap": "round" },
        paint: { "line-color": LATE_COLOUR, "line-width": ["case", ["==", ["get", "primary"], true], 3, 1.8], "line-opacity": 0.85 },
      });
      m.addLayer({
        id: "replay-landings",
        type: "circle",
        source: "replay-landings",
        paint: { "circle-radius": 4.5, "circle-color": LATE_COLOUR, "circle-stroke-color": "#0f1b26", "circle-stroke-width": 1 },
      });
      m.addLayer({
        id: "replay-pulses",
        type: "circle",
        source: "replay-pulses",
        paint: {
          "circle-radius": ["get", "radius"],
          "circle-color": "rgba(0,0,0,0)",
          "circle-stroke-color": ["case", ["==", ["get", "primary"], true], "#ef4444", "#fbbf24"],
          "circle-stroke-width": 2.5,
          "circle-stroke-opacity": ["get", "opacity"],
        },
      });
      m.addLayer({
        id: "replay-core",
        type: "circle",
        source: "replay-core",
        paint: { "circle-radius": ["get", "radius"], "circle-color": "#ea580c", "circle-opacity": 0.85, "circle-stroke-color": "#ffffff", "circle-stroke-width": 1.5 },
      });
      if (!compact) {
        m.addLayer({
          id: "replay-labels",
          type: "symbol",
          source: "replay-landings",
          layout: { "text-field": ["get", "label"], "text-size": 11, "text-offset": [0, 1.2], "text-font": ["Noto Sans Regular"] },
          paint: { "text-color": "#e7edf3", "text-halo-color": "#0f1b26", "text-halo-width": 1.5 },
        });
      }
      // A journey's route: lateness along the line, its stops, and where it lost 3+ minutes.
      const faint = ["case", ["==", ["get", "after"], true], 0.25, 1] as unknown as number;
      m.addLayer({ id: "route-line", type: "line", source: "route-line", layout: { "line-cap": "round", "line-join": "round" }, paint: { "line-color": LATE_COLOUR, "line-width": 4, "line-opacity": faint } });
      m.addLayer({ id: "route-stops", type: "circle", source: "route-stops", paint: { "circle-radius": ["case", ["==", ["get", "chosen"], true], 6, 3.5], "circle-color": "#e7edf3", "circle-stroke-color": "#0f1b26", "circle-stroke-width": 1.5, "circle-opacity": faint } });
      m.addLayer({ id: "route-losses", type: "circle", source: "route-losses", paint: { "circle-radius": ["get", "radius"], "circle-color": "#ea580c", "circle-opacity": ["case", ["==", ["get", "after"], true], 0.25, 0.9], "circle-stroke-color": "#ffffff", "circle-stroke-width": 1.5 } });
      if (!compact) {
        m.addLayer({ id: "route-loss-labels", type: "symbol", source: "route-losses", layout: { "text-field": ["get", "label"], "text-size": 12, "text-offset": [0, -1.5], "text-font": ["Noto Sans Regular"] }, paint: { "text-color": "#fdba74", "text-halo-color": "#0f1b26", "text-halo-width": 1.5 } });
        m.addLayer({ id: "route-stop-labels", type: "symbol", source: "route-stops", layout: { "text-field": ["get", "label"], "text-size": 11, "text-offset": [0, 1.2], "text-font": ["Noto Sans Regular"], "text-optional": true }, paint: { "text-color": "#cbd5e1", "text-halo-color": "#0f1b26", "text-halo-width": 1.5 } });
      }
      ready.current = true;
      sync();
    });
    return () => {
      ready.current = false;
      m.remove();
      map.current = null;
    };
    // The map is created once; data changes go through sync().
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [compact]);

  function sync() {
    const m = map.current;
    if (!m || !ready.current) return;
    const { hotspots: h, incidents: inc, metric: met, selected: sel, replay: rep } = latest.current;
    (m.getSource("hotspots") as GeoJSONSource).setData(hotspotFeatures(h, met));
    (m.getSource("incidents") as GeoJSONSource).setData(incidentFeatures(rep ? [] : inc));
    // While an incident replays, the day's hotspots step back so the spread stands out.
    m.setPaintProperty("hotspot-circles", "circle-opacity", rep ? 0.12 : 0.55);
    m.setPaintProperty("hotspot-circles", "circle-stroke-opacity", rep ? 0.25 : 1);
    if (m.getLayer("hotspot-labels")) m.setPaintProperty("hotspot-labels", "text-opacity", rep ? 0.3 : 1);
    const r = routeFeatures(latest.current.route);
    (m.getSource("route-line") as GeoJSONSource).setData(r.line);
    (m.getSource("route-stops") as GeoJSONSource).setData(r.stops);
    (m.getSource("route-losses") as GeoJSONSource).setData(r.losses);
    drawReplay();
    m.setPaintProperty("hotspot-circles", "circle-stroke-color", ["case", ["==", ["get", "stanox"], sel ?? ""], "#ffffff", "#fbbf24"]);
    m.setPaintProperty("hotspot-circles", "circle-stroke-width", ["case", ["==", ["get", "stanox"], sel ?? ""], 2.5, 1]);
  }

  useEffect(sync, [hotspots, incidents, metric, selected, replay?.detail, route]);

  // A new journey: frame its whole route.
  const routeStops = route?.stops;
  useEffect(() => {
    const m = map.current;
    const mapped = (routeStops ?? []).filter((s) => s.on_map && s.latitude !== null && s.longitude !== null);
    if (!m || mapped.length === 0) return;
    const bounds = new maplibregl.LngLatBounds([mapped[0].longitude!, mapped[0].latitude!], [mapped[0].longitude!, mapped[0].latitude!]);
    for (const s of mapped) bounds.extend([s.longitude!, s.latitude!]);
    m.fitBounds(bounds, { padding: compact ? 16 : 50, maxZoom: 10, duration: 700 });
  }, [routeStops, compact]);

  // Each replay frame: only the four small replay sources change.
  function drawReplay() {
    const m = map.current;
    if (!m || !ready.current) return;
    const rep = latest.current.replay;
    const frame = rep ? rippleFrame(rep.detail, rep.timeline, rep.elapsed) : null;
    (m.getSource("replay-arcs") as GeoJSONSource).setData(frame?.arcs ?? EMPTY);
    (m.getSource("replay-landings") as GeoJSONSource).setData(frame?.landings ?? EMPTY);
    (m.getSource("replay-pulses") as GeoJSONSource).setData(frame?.pulses ?? EMPTY);
    (m.getSource("replay-core") as GeoJSONSource).setData(frame?.core ?? EMPTY);
  }

  useEffect(drawReplay, [replay]);

  // A new incident: frame it together with every place its trains reached.
  const detail = replay?.detail;
  useEffect(() => {
    const m = map.current;
    if (!m || !detail || !detail.on_map || detail.latitude === null || detail.longitude === null) return;
    const bounds = new maplibregl.LngLatBounds([detail.longitude, detail.latitude], [detail.longitude, detail.latitude]);
    for (const e of detail.events) {
      if (e.went_to.on_map && e.went_to.longitude !== null && e.went_to.latitude !== null) {
        bounds.extend([e.went_to.longitude, e.went_to.latitude]);
      }
    }
    m.fitBounds(bounds, { padding: compact ? 16 : 70, maxZoom: 9, duration: 900 });
  }, [detail, compact]);

  return <div ref={container} className={compact ? "delay-map compact" : "delay-map"} role="img" aria-label="Map of Great Britain with circles sized by delay created at each station" />;
}
