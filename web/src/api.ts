// FastAPI(/api) 응답 형태. 칸 이름은 api/app.py와 같다.
import type { Candle } from "./chart";

export type Market = {
  market: string;
  korean_name: string;
  english_name: string;
  is_warning: boolean;
  caution_flags: string[];
  close: number | null;
  last_minute: string | null;
  synced_at: string | null;
};

export type OrderbookMinute = {
  minute_start: string;
  spread_bps_avg: number | null;
  imbalance_close: number | null;
  bid_size_l1_5_close: number | null;
  ask_size_l1_5_close: number | null;
  snapshot_count: number;
  last_event_at: string;
};

export type ReconDay = {
  recon_date: string;
  official_minutes: number;
  match_minutes: number;
  rounded_minutes: number;
  diff_minutes: number;
  missing_minutes: number;
  gap_missing_minutes: number;
  min_hour_ratio: number | null;
  complete: boolean;
  checked_at: string;
};

async function get<T>(path: string): Promise<T> {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return (await r.json()) as T;
}

export const api = {
  markets: () => get<Market[]>("/api/markets"),
  candles: (m: string, minutes = 120) =>
    get<Candle[]>(`/api/markets/${encodeURIComponent(m)}/candles?minutes=${minutes}`),
  orderbook: (m: string, minutes = 30) =>
    get<OrderbookMinute[]>(`/api/markets/${encodeURIComponent(m)}/orderbook?minutes=${minutes}`),
  recon: (days = 14) => get<ReconDay[]>(`/api/recon/daily?days=${days}`),
};
