import { useEffect, useRef, useState } from "react";

/**
 * A play/pause clock in milliseconds from 0 to `total`, advanced once per animation frame.
 * A new `resetKey` starts again from 0 and plays; with "reduce motion" set, it shows the end.
 */
export function useReplayClock(total: number | undefined, resetKey: unknown) {
  const [elapsed, setElapsed] = useState(0);
  const [playing, setPlaying] = useState(false);
  const at = useRef(0);
  at.current = elapsed;

  useEffect(() => {
    if (total === undefined) {
      setPlaying(false);
      return;
    }
    const reduce = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches ?? false;
    setElapsed(reduce ? total : 0);
    setPlaying(!reduce);
  }, [resetKey, total]);

  useEffect(() => {
    if (!playing || total === undefined) return;
    let frame = 0;
    let last = performance.now();
    const tick = (now: number) => {
      const next = Math.min(total, at.current + (now - last));
      last = now;
      setElapsed(next);
      if (next >= total) setPlaying(false);
      else frame = requestAnimationFrame(tick);
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [playing, total]);

  const toggle = () => {
    if (playing) setPlaying(false);
    else {
      if (total !== undefined && at.current >= total) setElapsed(0);
      setPlaying(true);
    }
  };
  const seek = (ms: number) => {
    setPlaying(false);
    setElapsed(ms);
  };
  return { elapsed, playing, toggle, seek };
}
