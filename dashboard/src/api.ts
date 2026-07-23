const API_BASE = import.meta.env.VITE_API_BASE || "http://localhost:8000";

async function get<T>(path: string): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`);
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json() as Promise<T>;
}

export type Overview = {
  window_minutes: number;
  generated_at: string;
  events: number;
  users: number;
  purchases: number;
  revenue: number;
  page_views: number;
  add_to_carts: number;
  alerts: number;
  critical_alerts: number;
  sessions: number;
  avg_duration_sec: number;
  conversion_rate_pct: number;
};

export type TsPoint = { minute: string; revenue: number; purchases: number; events: number };
export type FunnelStage = { stage: string; count: number };
export type CategoryRow = { category: string; purchases: number; revenue: number; users: number };
export type AlertRow = {
  alert_id: string;
  alert_time: string;
  user_id: string;
  alert_type: string;
  severity: string;
  score: number;
  reason: string;
  amount: number;
  country: string;
};
export type SessionRow = {
  session_id: string;
  user_id: string;
  duration_sec: number;
  event_count: number;
  purchases: number;
  revenue: number;
  country: string;
  device: string;
  converted: number;
};

export const api = {
  overview: (minutes = 30) => get<Overview>(`/api/overview?minutes=${minutes}`),
  timeseries: (minutes = 60) => get<TsPoint[]>(`/api/timeseries/revenue?minutes=${minutes}`),
  funnel: (minutes = 60) => get<FunnelStage[]>(`/api/funnel?minutes=${minutes}`),
  categories: (minutes = 60) => get<CategoryRow[]>(`/api/categories?minutes=${minutes}`),
  alerts: () => get<AlertRow[]>(`/api/alerts?limit=25`),
  sessions: () => get<SessionRow[]>(`/api/sessions/recent?limit=20`),
};
