import { lazy, Suspense, type ComponentProps } from "react";

// MapLibre is most of the bundle: load it only where a map is shown, so the rest of the app
// appears at once.
const DelayMap = lazy(() => import("./DelayMap").then((m) => ({ default: m.DelayMap })));

export function LazyDelayMap(props: ComponentProps<typeof DelayMap>) {
  return (
    <Suspense fallback={<div className={props.compact ? "delay-map compact" : "delay-map"} />}>
      <DelayMap {...props} />
    </Suspense>
  );
}
