import { useSearchParams } from "react-router-dom";

/** The selected day lives in the URL (?day=YYYY-MM-DD), so every view can be shared exactly.
 *  Undefined means "the latest day in gold", which the API resolves. */
export function useDay(): [string | undefined, (day: string | undefined) => void] {
  const [params, setParams] = useSearchParams();
  const day = params.get("day") ?? undefined;
  const setDay = (next: string | undefined) => {
    const updated = new URLSearchParams(params);
    if (next) updated.set("day", next);
    else updated.delete("day");
    setParams(updated, { replace: true });
  };
  return [day, setDay];
}
