import { api, type Health, type SystemStatus } from "../api";
import { AgeChart } from "../components/AgeChart";
import { bytes, londonTime } from "../explorer";
import { age, change, checkValue, dayState, HEADLINE, JOBS, jobState, lastDays, since, STATE_ICON, STATE_LABEL } from "../status";
import { useApi } from "../useApi";
import "./status.css";

const REFRESH_MS = 30_000;

function Badge({ state, label }: { state: Health; label?: string }) {
  return (
    <span className={`badge badge-${state}`}>
      <span aria-hidden="true">{STATE_ICON[state]}</span> {label ?? STATE_LABEL[state]}
    </span>
  );
}

export function Status() {
  const { data, error } = useApi(() => api.status(), [], REFRESH_MS);

  return (
    <main className="page status-page">
      <header>
        <div className="eyebrow">System</div>
        <h1 className="title">Status</h1>
        <p className="muted">
          How fresh each layer of the pipeline is, and whether the checks and jobs behind the numbers passed. Refreshes every 30
          seconds.
        </p>
      </header>
      {error && !data && <div className="error">{error}</div>}
      {!data && !error && <div className="skeleton" style={{ height: 320 }} />}
      {data && <StatusView s={data} />}
    </main>
  );
}

function StatusView({ s }: { s: SystemStatus }) {
  const charts = [
    { key: "feed", label: "Feed: newest message in Kafka" },
    { key: "bronze", label: "Bronze: time since last commit" },
    { key: "silver", label: "Silver: time since last commit" },
    { key: "gold", label: "Gold: time since last build" },
  ] as const;
  const okBy = Object.fromEntries(s.layers.map((l) => [l.key, l.ok_s]));
  const days = lastDays(s.now, 7);

  return (
    <>
      <section className={`card headline headline-${s.overall.state}`} aria-live="polite">
        <div className="headline-top">
          <Badge state={s.overall.state} label={HEADLINE[s.overall.state]} />
          <span className="muted small">
            {s.monitor.reporting ? `Measured ${age(s.monitor.age_s)} ago` : "The monitor is not reporting"}
            {s.monitor.errors.length > 0 && ` · not measured: ${s.monitor.errors.join(", ")}`}
          </span>
        </div>
        {s.overall.problems.length > 0 && (
          <ul className="problems">
            {s.overall.problems.map((p) => (
              <li key={p.text}>
                <Badge state={p.level} /> {p.text}
              </li>
            ))}
          </ul>
        )}
      </section>

      <section className="card">
        <h2>Freshness, layer by layer</h2>
        <p className="muted small">Data flows left to right: a stop shows here first, in the layer where it happened.</p>
        <ol className="layers">
          {s.layers.map((l) => (
            <li key={l.key} className={`layer layer-${l.state}`}>
              <div className="layer-name">{l.label}</div>
              <div className="layer-age">{age(l.age_s)}</div>
              <Badge state={l.state} />
              <p className="muted small">{l.meaning}</p>
              <p className="muted small">Healthy up to {age(l.ok_s)}</p>
            </li>
          ))}
        </ol>
      </section>

      <section className="card">
        <h2>Last 24 hours</h2>
        <p className="muted small">The worst minute of every 5. Gold climbs to ~15 minutes between builds and resets at each one.</p>
        <div className="charts">
          {charts.map((c) => (
            <AgeChart key={c.key} label={c.label} t={s.history.t} values={s.history[c.key]} okS={okBy[c.key]} />
          ))}
        </div>
      </section>

      <section className="card">
        <h2>Scheduled jobs</h2>
        <div className="grid-scroll">
          <table className="status-table">
            <thead>
              <tr>
                <th>Job</th>
                <th>Schedule</th>
                <th>Latest run</th>
                <th className="num">Took</th>
                <th>Last success</th>
                <th>Last 7 days (UTC)</th>
              </tr>
            </thead>
            <tbody>
              {s.jobs.map((j) => {
                const info = JOBS[j.dag_id] ?? { label: j.dag_id, schedule: "", does: "" };
                const byDay = Object.fromEntries(j.days.map((d) => [d.day, d]));
                return (
                  <tr key={j.dag_id}>
                    <td>
                      <strong>{info.label}</strong>
                      <div className="muted small">{info.does}</div>
                    </td>
                    <td className="small">{info.schedule}</td>
                    <td>
                      <Badge state={jobState(j.state)} label={j.state ?? "never"} />
                      <div className="muted small">{j.started_at ? `${age(since(j.started_at, s.now))} ago` : ""}</div>
                    </td>
                    <td className="num">{j.duration_s === null ? "–" : age(j.duration_s)}</td>
                    <td className="small">{j.last_success_at ? `${age(since(j.last_success_at, s.now))} ago` : "never"}</td>
                    <td>
                      <div className="day-strip">
                        {days.map((d) => {
                          const run = byDay[d];
                          const state = dayState(run);
                          const text = run ? `${d}: ${run.ok} succeeded, ${run.failed} failed` : `${d}: no runs`;
                          return (
                            <span key={d} className={`day day-${state}`} title={text} aria-label={text}>
                              {state === "ok" ? "" : STATE_ICON[state]}
                            </span>
                          );
                        })}
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      <div className="status-grid">
        <section className="card">
          <h2>Quality checks</h2>
          {s.quality.latest ? (
            <>
              <p className="small">
                <strong>
                  {s.quality.latest.passed} of {s.quality.latest.checks} passed
                </strong>{" "}
                <span className="muted">
                  for {s.quality.latest.checked_day} · run {londonTime(s.quality.latest.run_at)}
                </span>
              </p>
              <table className="status-table">
                <tbody>
                  {s.quality.checks.map((c) => (
                    <tr key={`${c.table_name}.${c.check_name}`}>
                      <td>
                        <Badge state={c.passed ? "ok" : "late"} label={c.passed ? "Pass" : "Fail"} />
                      </td>
                      <td>
                        <span className="mono small">{c.check_name}</span>
                        <div className="muted small">{c.description ?? c.table_name}</div>
                      </td>
                      <td className="num mono small">{checkValue(c.value)}</td>
                      <td className="mono small muted">{c.rule}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <p className="muted small">
                Earlier runs:{" "}
                {s.quality.runs.map((r) => (
                  <span
                    key={r.run_at}
                    className={`day day-${r.passed === r.checks ? "ok" : "late"}`}
                    title={`${r.checked_day}: ${r.passed} of ${r.checks} passed`}
                    aria-label={`${r.checked_day}: ${r.passed} of ${r.checks} passed`}
                  />
                ))}
              </p>
            </>
          ) : (
            <p className="muted">No quality runs found.</p>
          )}
        </section>

        <section className="card">
          <h2>Alarms</h2>
          {s.alarms.readable ? (
            <ul className="plain-list">
              {s.alarms.items?.map((a) => (
                <li key={a.name}>
                  <Badge state={a.status === "FIRING" ? "down" : a.status === "OK" ? "ok" : "unknown"} label={a.status} /> {a.name}
                  {a.status === "FIRING" && a.since && <span className="muted small"> since {londonTime(a.since)}</span>}
                </li>
              ))}
            </ul>
          ) : (
            <p className="muted small">
              Alarm states cannot be read here ({s.alarms.reason}). The alarms still run in Oracle Monitoring and email when they
              fire: feed stale, monitoring silent, disk.
            </p>
          )}
          <h2 className="spaced">Disk</h2>
          <div className="meter" role="meter" aria-valuemin={0} aria-valuemax={100} aria-valuenow={s.disk_used_pct ?? 0} aria-label="Disk used">
            <span style={{ width: `${s.disk_used_pct ?? 0}%` }} />
          </div>
          <p className="small">{s.disk_used_pct === null ? "–" : `${s.disk_used_pct} % used`} <span className="muted">· attention at 85 %</span></p>
        </section>
      </div>

      <section className="card">
        <h2>Last night's maintenance</h2>
        <p className="muted small">
          {s.maintenance.started_at ? `Started ${londonTime(s.maintenance.started_at)}. ` : ""}
          Compaction rewrites many small files into few, folds delete files into the data, and drops old snapshots.
        </p>
        <div className="grid-scroll">
          <table className="status-table">
            <thead>
              <tr>
                <th>Table</th>
                <th className="num">Data files</th>
                <th className="num">Delete files</th>
                <th className="num">Snapshots</th>
                <th className="num">Size</th>
                <th className="num">Took</th>
              </tr>
            </thead>
            <tbody>
              {s.maintenance.tables.map((m) => (
                <tr key={`${m.table_name}-${m.started_at}`}>
                  <td className="mono small">{m.table_name}</td>
                  <td className="num">{change(m.data_files_before, m.data_files_after)}</td>
                  <td className="num">{change(m.delete_files_before, m.delete_files_after)}</td>
                  <td className="num">{change(m.snapshots_before, m.snapshots_after)}</td>
                  <td className="num">
                    {m.data_bytes_before === null ? "–" : `${bytes(m.data_bytes_before)} → ${bytes(m.data_bytes_after)}`}
                  </td>
                  <td className="num">{m.duration_s === null ? "–" : age(m.duration_s)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="card">
        <h2>Containers</h2>
        <div className="grid-scroll">
          <table className="status-table">
            <thead>
              <tr>
                <th>Service</th>
                <th>State</th>
                <th className="num">Restarts</th>
                <th>Up for</th>
              </tr>
            </thead>
            <tbody>
              {s.containers.map((c) => {
                const ok = c.state === "running" ? c.health !== "unhealthy" : c.exit_code === 0;
                return (
                  <tr key={c.service}>
                    <td className="mono small">{c.service}</td>
                    <td>
                      <Badge
                        state={ok ? "ok" : "down"}
                        label={c.state === "running" ? (c.health ?? "running") : `${c.state} (${c.exit_code})`}
                      />
                    </td>
                    <td className="num">{c.restarts}</td>
                    <td className="small">{c.state === "running" ? age(since(c.started_at, s.now)) : "one-off, finished"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </>
  );
}
