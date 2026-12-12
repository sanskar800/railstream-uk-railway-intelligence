import { lazy, Suspense, type ComponentProps } from "react";

// CodeMirror is only needed on the Explorer page: its own chunk, loaded when the editor appears.
const SqlEditor = lazy(() => import("./SqlEditor").then((m) => ({ default: m.SqlEditor })));

export function LazySqlEditor(props: ComponentProps<typeof SqlEditor>) {
  return (
    <Suspense fallback={<div className="sql-editor skeleton" />}>
      <SqlEditor {...props} />
    </Suspense>
  );
}
