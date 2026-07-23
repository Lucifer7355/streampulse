import { useEffect, useState } from "react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import {
  api,
  type AlertRow,
  type CategoryRow,
  type FunnelStage,
  type Overview,
  type SessionRow,
  type TsPoint,
} from "./api";

function money(n: number | undefined) {
  return `$${Number(n || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })}`;
}

function fmtTime(v: string) {
  try {
    return new Date(v).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  } catch {
    return v;
  }
}

export default function App() {
  const [overview, setOverview] = useState<Overview | null>(null);
  const [series, setSeries] = useState<TsPoint[]>([]);
  const [funnel, setFunnel] = useState<FunnelStage[]>([]);
  const [categories, setCategories] = useState<CategoryRow[]>([]);
  const [alerts, setAlerts] = useState<AlertRow[]>([]);
  const [sessions, setSessions] = useState<SessionRow[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [tick, setTick] = useState(0);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        const [o, t, f, c, a, s] = await Promise.all([
          api.overview(30),
          api.timeseries(60),
          api.funnel(60),
          api.categories(60),
          api.alerts(),
          api.sessions(),
        ]);
        if (cancelled) return;
        setOverview(o);
        setSeries(t);
        setFunnel(f);
        setCategories(c);
        setAlerts(a);
        setSessions(s);
        setError(null);
        setTick((x) => x + 1);
      } catch (err) {
        if (!cancelled) setError(err instanceof Error ? err.message : "Failed to load");
      }
    }
    load();
    const id = setInterval(load, 4000);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, []);

  const chartData = series.map((p) => ({
    ...p,
    label: fmtTime(p.minute),
  }));

  return (
    <div className="page">
      <div className="bg-grid" aria-hidden />
      <div className="bg-glow" aria-hidden />

      <header className="top">
        <div>
          <p className="brand">StreamPulse</p>
          <h1>Real-time commerce analytics</h1>
          <p className="sub">
            Kafka → stream processor / Flink → ClickHouse · live every 4s
          </p>
        </div>
        <div className="status">
          <span className={`dot ${error ? "bad" : "ok"}`} />
          <span>{error ? `API: ${error}` : `Live · refresh #${tick}`}</span>
        </div>
      </header>

      <section className="kpis">
        <Kpi label="Events (30m)" value={Number(overview?.events || 0).toLocaleString()} />
        <Kpi label="Revenue" value={money(overview?.revenue)} accent />
        <Kpi label="Purchases" value={Number(overview?.purchases || 0).toLocaleString()} />
        <Kpi label="Conversion" value={`${Number(overview?.conversion_rate_pct || 0).toFixed(1)}%`} />
        <Kpi label="Fraud alerts" value={Number(overview?.alerts || 0).toLocaleString()} warn />
        <Kpi label="Active users" value={Number(overview?.users || 0).toLocaleString()} />
      </section>

      <section className="grid-2">
        <article className="panel">
          <div className="panel-head">
            <h2>Revenue & volume</h2>
            <span>Last 60 minutes</span>
          </div>
          <div className="chart">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={chartData}>
                <defs>
                  <linearGradient id="rev" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stopColor="#2dd4bf" stopOpacity={0.45} />
                    <stop offset="100%" stopColor="#2dd4bf" stopOpacity={0} />
                  </linearGradient>
                </defs>
                <CartesianGrid stroke="rgba(255,255,255,0.06)" vertical={false} />
                <XAxis dataKey="label" tick={{ fill: "#8b9bb4", fontSize: 11 }} axisLine={false} tickLine={false} minTickGap={24} />
                <YAxis tick={{ fill: "#8b9bb4", fontSize: 11 }} axisLine={false} tickLine={false} width={48} />
                <Tooltip
                  contentStyle={{ background: "#0f1724", border: "1px solid #243247", borderRadius: 8 }}
                  labelStyle={{ color: "#cbd5e1" }}
                />
                <Area type="monotone" dataKey="revenue" stroke="#2dd4bf" fill="url(#rev)" strokeWidth={2} name="Revenue" />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </article>

        <article className="panel">
          <div className="panel-head">
            <h2>Conversion funnel</h2>
            <span>Event counts</span>
          </div>
          <div className="chart">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={funnel} layout="vertical" margin={{ left: 16 }}>
                <CartesianGrid stroke="rgba(255,255,255,0.06)" horizontal={false} />
                <XAxis type="number" tick={{ fill: "#8b9bb4", fontSize: 11 }} axisLine={false} tickLine={false} />
                <YAxis type="category" dataKey="stage" width={100} tick={{ fill: "#cbd5e1", fontSize: 12 }} axisLine={false} tickLine={false} />
                <Tooltip contentStyle={{ background: "#0f1724", border: "1px solid #243247", borderRadius: 8 }} />
                <Bar dataKey="count" fill="#38bdf8" radius={[0, 6, 6, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </article>
      </section>

      <section className="grid-2">
        <article className="panel">
          <div className="panel-head">
            <h2>Category revenue</h2>
            <span>OLAP rollup</span>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Category</th>
                  <th>Revenue</th>
                  <th>Purchases</th>
                  <th>Users</th>
                </tr>
              </thead>
              <tbody>
                {categories.map((c) => (
                  <tr key={c.category}>
                    <td>{c.category}</td>
                    <td className="mono">{money(c.revenue)}</td>
                    <td className="mono">{c.purchases}</td>
                    <td className="mono">{c.users}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </article>

        <article className="panel">
          <div className="panel-head">
            <h2>Fraud alerts</h2>
            <span>Stream rules</span>
          </div>
          <div className="alerts">
            {alerts.length === 0 && <p className="empty">Waiting for anomaly signals…</p>}
            {alerts.map((a) => (
              <div key={a.alert_id} className={`alert sev-${a.severity}`}>
                <div className="alert-top">
                  <strong>{a.alert_type}</strong>
                  <span>{a.severity}</span>
                </div>
                <p>{a.reason}</p>
                <div className="alert-meta">
                  <span>{a.user_id}</span>
                  <span>{money(a.amount)}</span>
                  <span>{fmtTime(a.alert_time)}</span>
                </div>
              </div>
            ))}
          </div>
        </article>
      </section>

      <section className="panel">
        <div className="panel-head">
          <h2>Closed sessions</h2>
          <span>Gap-based session windows</span>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>User</th>
                <th>Country</th>
                <th>Device</th>
                <th>Duration</th>
                <th>Events</th>
                <th>Revenue</th>
                <th>Converted</th>
              </tr>
            </thead>
            <tbody>
              {sessions.map((s) => (
                <tr key={s.session_id}>
                  <td className="mono">{s.user_id}</td>
                  <td>{s.country}</td>
                  <td>{s.device}</td>
                  <td className="mono">{s.duration_sec}s</td>
                  <td className="mono">{s.event_count}</td>
                  <td className="mono">{money(s.revenue)}</td>
                  <td>{s.converted ? "yes" : "no"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <footer>
        <span>Pipeline: producer → Kafka → tumbling/session/fraud processor → ClickHouse → API</span>
        <span>Flink UI: localhost:8081</span>
      </footer>
    </div>
  );
}

function Kpi({
  label,
  value,
  accent,
  warn,
}: {
  label: string;
  value: string;
  accent?: boolean;
  warn?: boolean;
}) {
  return (
    <div className={`kpi ${accent ? "accent" : ""} ${warn ? "warn" : ""}`}>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}
