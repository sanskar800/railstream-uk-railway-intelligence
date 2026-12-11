import "maplibre-gl/dist/maplibre-gl.css";
import "./map.css";

import maplibregl, { type GeoJSONSource, type Map as MapLibre } from "maplibre-gl";
import { useEffect, useRef } from "react";

import type { Hotspot, Incident } from "../api";
import { placeName } from "../format";

// OpenFreeMap: open-source vector tiles, no API key. Its style carries no attribution, but the
// OpenStreetMap data licence (ODbL) requires one, so it is added here.
const STYLE = "https://tiles.openfreemap.org/styles/dark";
const ATTRIBUTION = "© OpenStreetMap contributors · OpenMapTiles · OpenFreeMap";
const GB_BOUNDS: [[number, number], [number, number]] = [[-6.6, 49.8], [1.9, 58.8]];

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
  ripple,
}: {
  hotspots: Hotspot[];
  incidents?: Incident[];
  metric?: Metric;
  compact?: boolean;
  selected?: string;
  onSelect?: (stanox: string) => void;
  ripple?: Incident | null;
}) {
  const container = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibre | null>(null);
  const ready = useRef(false);
  const latest = useRef({ hotspots, incidents, metric, selected, ripple });
  latest.current = { hotspots, incidents, metric, selected, ripple };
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
      m.addSource("ripple", { type: "geojson", data: incidentFeatures([]) });
      m.addLayer({
        id: "incident-rings",
        type: "circle",
        source: "incidents",
        paint: { "circle-radius": 30, "circle-color": "rgba(0,0,0,0)", "circle-stroke-color": "#fb923c", "circle-stroke-width": 1.5, "circle-stroke-opacity": 0.8 },
      });
      m.addLayer({
        id: "ripple-ring",
        type: "circle",
        source: "ripple",
        paint: { "circle-radius": 0, "circle-color": "rgba(0,0,0,0)", "circle-stroke-color": "#fb923c", "circle-stroke-width": 2, "circle-stroke-opacity": 0 },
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
    const { hotspots: h, incidents: inc, metric: met, selected: sel, ripple: rip } = latest.current;
    (m.getSource("hotspots") as GeoJSONSource).setData(hotspotFeatures(h, met));
    (m.getSource("incidents") as GeoJSONSource).setData(incidentFeatures(inc));
    (m.getSource("ripple") as GeoJSONSource).setData(incidentFeatures(rip ? [rip] : []));
    m.setPaintProperty("hotspot-circles", "circle-stroke-color", ["case", ["==", ["get", "stanox"], sel ?? ""], "#ffffff", "#fbbf24"]);
    m.setPaintProperty("hotspot-circles", "circle-stroke-width", ["case", ["==", ["get", "stanox"], sel ?? ""], 2.5, 1]);
  }

  useEffect(sync, [hotspots, incidents, metric, selected, ripple]);

  // Ripple: rings expand from the incident's location while it is selected.
  useEffect(() => {
    if (!ripple) return;
    let frame = 0;
    const started = performance.now();
    const tick = (now: number) => {
      const m = map.current;
      if (m && ready.current && m.getLayer("ripple-ring")) {
        const phase = ((now - started) % 2200) / 2200;
        m.setPaintProperty("ripple-ring", "circle-radius", 8 + 80 * phase);
        m.setPaintProperty("ripple-ring", "circle-stroke-opacity", 0.9 * (1 - phase));
      }
      frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [ripple]);

  return <div ref={container} className={compact ? "delay-map compact" : "delay-map"} role="img" aria-label="Map of Great Britain with circles sized by delay created at each station" />;
}
