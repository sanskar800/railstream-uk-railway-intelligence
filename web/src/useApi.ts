import { useEffect, useRef, useState } from "react";

export interface ApiState<T> {
  data: T | undefined;
  error: string | undefined;
  loading: boolean;
}

/**
 * Load `load()` whenever `deps` change and, if `refreshMs` is set, again on that interval.
 * A newer request always wins over an older one that resolves late.
 */
export function useApi<T>(load: () => Promise<T>, deps: unknown[], refreshMs?: number): ApiState<T> {
  const [state, setState] = useState<ApiState<T>>({ data: undefined, error: undefined, loading: true });
  const generation = useRef(0);

  useEffect(() => {
    let cancelled = false;
    const run = () => {
      const mine = ++generation.current;
      setState((s) => ({ ...s, loading: true }));
      load()
        .then((data) => {
          if (!cancelled && mine === generation.current) setState({ data, error: undefined, loading: false });
        })
        .catch((err: Error) => {
          if (!cancelled && mine === generation.current) setState((s) => ({ ...s, error: err.message, loading: false }));
        });
    };
    run();
    const timer = refreshMs ? window.setInterval(run, refreshMs) : undefined;
    return () => {
      cancelled = true;
      if (timer) window.clearInterval(timer);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);

  return state;
}
