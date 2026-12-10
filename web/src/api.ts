// FastAPI(/api) 응답 형태. 칸 이름은 api/app.py와 같다.
import type { Candle } from "./chart";

export type Market = {
  market: string;
  korean_name: string;
  english_name: string;
  is_warning: boolean;
  caution_flags: string[];
  /** 현재가: 실시간 표가 마지막 확정 분보다 새로우면 그 값, 아니면 마지막 1분 종가 */
  close: number | null;
  /** 마지막 확정 1분 캔들의 종가 */
  candle_close: number | null;
  /** 현재가의 시각(실시간 값이면 업비트 시각, 아니면 마지막 분의 끝) */
  price_at: string | null;
  last_minute: string | null;
  synced_at: string | null;
  /** 마지막 분까지 60분의 거래대금 합(원) */
  notional_60m: number | null;
  /** 마지막 분까지 60분의 1분 종가(오래된 것부터) */
  closes_60m: number[] | null;
  /** 마지막 호가 분의 1분 평균 스프레드(bps) */
  spread_bps: number | null;
  /** 그 60분 전 스프레드(bps) */
  spread_bps_60m_ago: number | null;
  /** 최근 10분 안의 마지막 1분 예측: 다음 5분 안에 급변동이 올 확률(0~1). 없으면 null */
  risk_prob: number | null;
  /** 그 예측의 기준 분 */
  risk_minute: string | null;
};

export type RiskMinute = { minute_start: string; prob: number };

export type OrderbookMinute = {
  minute_start: string;
  spread_bps_avg: number | null;
  imbalance_close: number | null;
  bid_size_l1_5_close: number | null;
  ask_size_l1_5_close: number | null;
  snapshot_count: number;
  last_event_at: string;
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
  /** 5·15·30분봉 count개(1분 캔들을 서버가 묶음, 업비트 분봉과 같은 경계) */
  bars: (m: string, interval: number, count = 120) =>
    get<Candle[]>(
      `/api/markets/${encodeURIComponent(m)}/candles?interval=${interval}&count=${count}`,
    ),
  orderbook: (m: string, minutes = 60) =>
    get<OrderbookMinute[]>(`/api/markets/${encodeURIComponent(m)}/orderbook?minutes=${minutes}`),
  risk: (m: string, minutes = 120) =>
    get<RiskMinute[]>(`/api/markets/${encodeURIComponent(m)}/risk?minutes=${minutes}`),
};
