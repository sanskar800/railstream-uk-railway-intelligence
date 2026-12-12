import { useCallback, useEffect, useMemo, useState, type FormEvent } from "react";
import { useSearchParams } from "react-router-dom";

import {
  ApiError,
  explorer,
  type CatalogNamespace,
  type ExplorerSession,
  type QueryResult,
  type TableDetail,
} from "../api";
import { LazySqlEditor } from "../components/LazySqlEditor";
import { bytes, cellText, completionSchema, EXAMPLES, isNumeric, LAYERS, londonTime, seconds, starterSql } from "../explorer";
import { num } from "../format";
import "./explorer.css";

const SAVED_SQL = "railstream-explorer-sql";

export function Explorer() {
  const [session, setSession] = useState<ExplorerSession>();
  const [error, setError] = useState<string>();
  const check = useCallback(() => {
    explorer.session().then(setSession).catch((e: Error) => setError(e.message));
  }, []);
  useEffect(check, [check]);
  const signedOut = useCallback(() => setSession((s) => s && { ...s, signed_in: false }), []);

  return (
    <main className="page explorer-page">
      <header className="explorer-head">
        <div>
          <div className="eyebrow">For developers</div>
          <h1 className="title">Data Explorer</h1>
          <p className="muted">
            The lakehouse's Iceberg tables, read-only: browse the catalog, preview a table, run SQL (DuckDB). One SELECT at a
            time; 1,000 rows on screen, 50,000 in a CSV; 30 seconds per query.
          </p>
        </div>
        {session?.signed_in && (
          <button className="ghost-button" onClick={() => explorer.logout().finally(signedOut)}>
            Sign out
          </button>
        )}
      </header>
      {error && <div className="error">{error}</div>}
      {!session && !error && <div className="skeleton" style={{ height: 160 }} />}
      {session && !session.enabled && (
        <div className="card">
          <h2>The Explorer is switched off on this server</h2>
          <p className="muted">It is enabled by setting EXPLORER_PASSWORD (12 or more characters) for the API.</p>
        </div>
      )}
      {session?.enabled && !session.signed_in && <SignIn onSignedIn={check} />}
      {session?.signed_in && <Workspace onSignedOut={signedOut} />}
    </main>
  );
}

function SignIn({ onSignedIn }: { onSignedIn: () => void }) {
  const [password, setPassword] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();

  const submit = (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    setError(undefined);
    explorer
      .login(password)
      .then(onSignedIn)
      .catch((e: Error) => setError(e.message))
      .finally(() => setBusy(false));
  };

  return (
    <form className="card sign-in" onSubmit={submit}>
      <h2>Sign in</h2>
      <p className="muted">The Explorer runs SQL on the live lakehouse, so it needs the Explorer password.</p>
      <label>
        Password
        <input type="password" autoComplete="current-password" value={password} onChange={(e) => setPassword(e.target.value)} autoFocus />
      </label>
      {error && <div className="error">{error}</div>}
      <button className="run-button" disabled={busy || !password}>
        {busy ? "Signing in…" : "Sign in"}
      </button>
    </form>
  );
}

type Tab = "query" | "table";

function Workspace({ onSignedOut }: { onSignedOut: () => void }) {
  const [params, setParams] = useSearchParams();
  const selected = params.get("table"); // "gold.locations"
  const tab: Tab = params.get("tab") === "query" || !selected ? "query" : "table";
  const [catalog, setCatalog] = useState<CatalogNamespace[]>();
  const [catalogError, setCatalogError] = useState<string>();
  const [sql, setSql] = useState(() => localStorage.getItem(SAVED_SQL) ?? EXAMPLES[0].sql);
  const [result, setResult] = useState<QueryResult>();
  const [queryError, setQueryError] = useState<string>();
  const [running, setRunning] = useState(false);
  const [downloading, setDownloading] = useState(false);

  // Any 401 (the 12-hour session ended) goes back to the sign-in form.
  const guard = useCallback(
    (e: Error, show: (message: string) => void) => {
      if (e instanceof ApiError && e.status === 401) onSignedOut();
      else show(e.message);
    },
    [onSignedOut],
  );

  useEffect(() => {
    explorer.catalog().then(setCatalog).catch((e: Error) => guard(e, setCatalogError));
  }, [guard]);

  useEffect(() => localStorage.setItem(SAVED_SQL, sql), [sql]);

  const schema = useMemo(() => completionSchema(catalog ?? []), [catalog]);

  const show = (next: { table?: string | null; tab?: Tab }) => {
    const p = new URLSearchParams(params);
    if (next.table !== undefined) {
      if (next.table) p.set("table", next.table);
      else p.delete("table");
    }
    if (next.tab) p.set("tab", next.tab);
    setParams(p, { replace: true });
  };

  const run = useCallback(() => {
    if (running || !sql.trim()) return;
    setRunning(true);
    setQueryError(undefined);
    explorer
      .query(sql)
      .then(setResult)
      .catch((e: Error) => guard(e, setQueryError))
      .finally(() => setRunning(false));
  }, [guard, running, sql]);

  const download = () => {
    setDownloading(true);
    setQueryError(undefined);
    explorer
      .csv(sql)
      .then(({ blob, filename }) => {
        const url = URL.createObjectURL(blob);
        const link = Object.assign(document.createElement("a"), { href: url, download: filename });
        link.click();
        URL.revokeObjectURL(url);
      })
      .catch((e: Error) => guard(e, setQueryError))
      .finally(() => setDownloading(false));
  };

  const queryTable = (sqlName: string) => {
    setSql(starterSql(sqlName));
    show({ tab: "query" });
  };

  return (
    <div className="explorer-layout">
      <nav className="card catalog-tree" aria-label="Catalog">
        <h2>Catalog</h2>
        <p className="muted small">Iceberg REST catalog · warehouse railstream</p>
        {catalogError && <div className="error">{catalogError}</div>}
        {!catalog && !catalogError && <div className="skeleton" style={{ height: 240 }} />}
        {catalog?.map((ns) => (
          <section key={ns.namespace}>
            <h3>
              {ns.namespace} <span className="muted">{ns.tables.length}</span>
            </h3>
            <p className="muted small">{LAYERS[ns.namespace]}</p>
            <ul>
              {ns.tables.map((t) => {
                const id = `${ns.namespace}.${t.name}`;
                return (
                  <li key={id}>
                    <button className={id === selected && tab === "table" ? "on" : ""} onClick={() => show({ table: id, tab: "table" })} title={t.columns.join(", ")}>
                      {t.name}
                    </button>
                  </li>
                );
              })}
            </ul>
          </section>
        ))}
      </nav>

      <div className="explorer-main">
        <div className="segmented light" role="tablist">
          <button role="tab" aria-selected={tab === "query"} className={tab === "query" ? "on" : ""} onClick={() => show({ tab: "query" })}>
            SQL
          </button>
          <button
            role="tab"
            aria-selected={tab === "table"}
            className={tab === "table" ? "on" : ""}
            disabled={!selected}
            onClick={() => show({ tab: "table" })}
          >
            {selected ? `Table · ${selected}` : "Table"}
          </button>
        </div>

        {tab === "table" && selected ? (
          <TablePanel key={selected} id={selected} onQuery={queryTable} guard={guard} />
        ) : (
          <section className="card query-card">
            <div className="examples" aria-label="Example queries">
              {EXAMPLES.map((e) => (
                <button key={e.label} onClick={() => setSql(e.sql)}>
                  {e.label}
                </button>
              ))}
            </div>
            <LazySqlEditor value={sql} onChange={setSql} onRun={run} schema={schema} />
            <div className="query-actions">
              <button className="run-button" onClick={run} disabled={running || !sql.trim()}>
                {running ? "Running…" : "Run"} <kbd>Ctrl ↵</kbd>
              </button>
              <button className="ghost-button" onClick={download} disabled={downloading || !sql.trim()}>
                {downloading ? "Preparing CSV…" : "Download CSV"}
              </button>
              {result && !queryError && (
                <span className="muted small">
                  {num(result.rows.length)} {result.rows.length === 1 ? "row" : "rows"}
                  {result.truncated && ` (the first ${num(result.row_cap ?? result.rows.length)}; the CSV has up to 50,000)`} ·{" "}
                  {seconds(result.elapsed_ms)}
                </span>
              )}
            </div>
            {queryError && <div className="error mono">{queryError}</div>}
            {result && !queryError && <ResultGrid result={result} />}
          </section>
        )}
      </div>
    </div>
  );
}

function TablePanel({ id, onQuery, guard }: { id: string; onQuery: (sqlName: string) => void; guard: (e: Error, show: (m: string) => void) => void }) {
  const [namespace, table] = id.split(".", 2);
  const [detail, setDetail] = useState<TableDetail>();
  const [preview, setPreview] = useState<QueryResult>();
  const [error, setError] = useState<string>();
  const [previewError, setPreviewError] = useState<string>();

  useEffect(() => {
    explorer.table(namespace, table).then(setDetail).catch((e: Error) => guard(e, setError));
    explorer.preview(namespace, table).then(setPreview).catch((e: Error) => guard(e, setPreviewError));
  }, [namespace, table, guard]);

  if (error) return <div className="error">{error}</div>;
  if (!detail) return <div className="card skeleton" style={{ height: 320 }} />;

  const facts: [string, string][] = [
    ["Rows", detail.records === null ? "–" : num(detail.records)],
    ["Data files", detail.data_files === null ? "–" : num(detail.data_files)],
    // DuckDB-written snapshots (gold) do not record file sizes: shown only when known.
    ...(detail.size_bytes === null ? [] : [["Size", bytes(detail.size_bytes)] as [string, string]]),
    ["Delete files", detail.delete_files === null ? "–" : num(detail.delete_files)],
    ["Deleted positions", detail.position_deletes === null ? "–" : num(detail.position_deletes)],
    ["Snapshots", num(detail.snapshot_count)],
  ];

  return (
    <>
      <section className="card table-head">
        <div className="table-title">
          <div>
            <h2 className="mono">{detail.sql_name}</h2>
            <p className="muted small">
              Iceberg v{detail.format_version} · last commit {detail.last_updated ? londonTime(detail.last_updated) : "–"} ·{" "}
              <span className="mono">{detail.location}</span>
            </p>
          </div>
          <button className="run-button" onClick={() => onQuery(detail.sql_name)}>
            Query this table
          </button>
        </div>
        <dl className="table-facts">
          {facts.map(([label, value]) => (
            <div key={label}>
              <dt>{label}</dt>
              <dd>{value}</dd>
            </div>
          ))}
        </dl>
        {detail.position_deletes !== null && detail.position_deletes > 0 && (
          <p className="muted small">
            Deleted positions are rows marked deleted in delete files (merge-on-read) and not yet compacted away; the
            nightly maintenance folds them in.
          </p>
        )}
      </section>

      <div className="table-grid">
        <section className="card">
          <h2>Columns ({detail.columns.length})</h2>
          <table className="schema-table">
            <thead>
              <tr>
                <th>#</th>
                <th>Name</th>
                <th>Type</th>
              </tr>
            </thead>
            <tbody>
              {detail.columns.map((c) => (
                <tr key={c.id}>
                  <td className="muted">{c.id}</td>
                  <td className="mono">
                    {c.name}
                    {c.required && <span className="muted"> · required</span>}
                  </td>
                  <td className="mono muted">{c.type}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>

        <section className="card">
          <h2>Layout</h2>
          <p className="small">
            <strong>Partitioned by: </strong>
            {detail.partitioning.length
              ? detail.partitioning.map((p) => `${p.transform}(${p.source})`).join(", ")
              : "not partitioned"}
          </p>
          <p className="small">
            <strong>Sorted by: </strong>
            {detail.sort_order.length ? detail.sort_order.map((o) => `${o.source} ${o.direction ?? ""}`).join(", ") : "no sort order"}
          </p>
          <h3 className="small-head">Properties</h3>
          <dl className="properties">
            {Object.entries(detail.properties).map(([k, v]) => (
              <div key={k}>
                <dt className="mono">{k}</dt>
                <dd className="mono">{v}</dd>
              </div>
            ))}
          </dl>
        </section>
      </div>

      <section className="card">
        <h2>
          Snapshots <span className="muted">(newest {detail.snapshots.length} of {num(detail.snapshot_count)})</span>
        </h2>
        <p className="muted small">Every commit is a snapshot: what it changed, and the table's size after it.</p>
        <div className="grid-scroll">
          <table className="result-table">
            <thead>
              <tr>
                <th>Committed (UK)</th>
                <th>Operation</th>
                <th className="num">Rows added</th>
                <th className="num">Rows deleted</th>
                <th className="num">Positions deleted</th>
                <th className="num">Rows after</th>
                <th className="num">Data files after</th>
                <th>Snapshot id</th>
              </tr>
            </thead>
            <tbody>
              {detail.snapshots.map((s) => (
                <tr key={s.snapshot_id} className={s.snapshot_id === detail.current_snapshot_id ? "current" : ""}>
                  <td>{londonTime(s.committed_at)}</td>
                  <td>
                    <span className={`op op-${s.operation}`}>{s.operation}</span>
                  </td>
                  <td className="num">{s.added_records === null ? "" : num(s.added_records)}</td>
                  <td className="num">{s.deleted_records === null ? "" : num(s.deleted_records)}</td>
                  <td className="num">{s.added_position_deletes === null ? "" : num(s.added_position_deletes)}</td>
                  <td className="num">{s.total_records === null ? "" : num(s.total_records)}</td>
                  <td className="num">{s.total_data_files === null ? "" : num(s.total_data_files)}</td>
                  <td className="mono muted">{s.snapshot_id}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="card">
        <h2>Preview</h2>
        <p className="muted small mono">{preview?.sql ?? `SELECT * FROM ${detail.sql_name} LIMIT 50`}</p>
        {previewError && <div className="error mono">{previewError}</div>}
        {!preview && !previewError && <div className="skeleton" style={{ height: 160 }} />}
        {preview && <ResultGrid result={preview} />}
      </section>
    </>
  );
}

function ResultGrid({ result }: { result: QueryResult }) {
  const numeric = result.columns.map((c) => isNumeric(c.type));
  if (!result.columns.length) return <p className="muted">No columns.</p>;
  return (
    <div className="grid-scroll results">
      <table className="result-table">
        <thead>
          <tr>
            {result.columns.map((c, i) => (
              <th key={i} className={numeric[i] ? "num" : ""}>
                {c.name}
                <span className="col-type">{c.type}</span>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {result.rows.length === 0 && (
            <tr>
              <td colSpan={result.columns.length} className="muted">
                No rows.
              </td>
            </tr>
          )}
          {result.rows.map((row, r) => (
            <tr key={r}>
              {row.map((cell, i) => (
                <td key={i} className={`${numeric[i] ? "num" : ""}${cell === null ? " null" : ""}`}>
                  {cellText(cell)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
