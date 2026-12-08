// 목록·개요용 순수 함수. 화면 컴포넌트와 나눠 테스트한다.
import type { Market } from "./api";

export type Direction = "up" | "down" | "flat";

/** 구간 첫 종가 대비 마지막 종가의 변동률(%). 값이 둘 미만이거나 첫 값이 0이면 null. */
export function changePct(closes: readonly (number | null)[] | null | undefined): number | null {
  const v = (closes ?? []).filter((x): x is number => x != null && Number.isFinite(x));
  if (v.length < 2 || v[0] === 0) return null;
  return ((v[v.length - 1] - v[0]) / v[0]) * 100;
}

export function direction(pct: number | null): Direction {
  if (pct == null || Math.abs(pct) < 0.005) return "flat";
  return pct > 0 ? "up" : "down";
}

/** 색만으로 구분하지 않게 ▲▼ 기호를 붙인다. */
export function formatChange(pct: number | null): string {
  if (pct == null) return "-";
  const d = direction(pct);
  if (d === "flat") return "0.00%";
  return d === "up" ? `▲ +${pct.toFixed(2)}%` : `▼ ${pct.toFixed(2)}%`;
}

/** 원 단위 금액을 억·만으로 줄인다. */
export function formatKrwShort(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "-";
  const a = Math.abs(v);
  if (a >= 1e8) return `${(v / 1e8).toLocaleString("ko-KR", { maximumFractionDigits: 1 })}억`;
  if (a >= 1e4) return `${Math.round(v / 1e4).toLocaleString("ko-KR")}만`;
  return Math.round(v).toLocaleString("ko-KR");
}

/** 값 배열을 w×h 안의 SVG 선 경로로. 빈 값은 건너뛰고, 둘 미만이면 빈 문자열. */
export function sparkPath(
  values: readonly (number | null)[] | null | undefined,
  w: number,
  h: number,
  pad = 2,
): string {
  const pts = (values ?? [])
    .map((v, i) => [i, v] as const)
    .filter((p): p is readonly [number, number] => p[1] != null && Number.isFinite(p[1]));
  if (pts.length < 2) return "";
  const n = (values ?? []).length;
  const ys = pts.map((p) => p[1]);
  const lo = Math.min(...ys);
  const hi = Math.max(...ys);
  const sx = w / Math.max(1, n - 1);
  return pts
    .map(([i, v], k) => {
      const y = pad + (hi === lo ? 0.5 : 1 - (v - lo) / (hi - lo)) * (h - 2 * pad);
      return `${k ? "L" : "M"}${(i * sx).toFixed(1)} ${y.toFixed(1)}`;
    })
    .join(" ");
}

export type Row = Market & { pct: number | null };

/** 마켓마다 최근 60분 변동률을 붙인다. */
export function withChange(markets: Market[]): Row[] {
  return markets.map((m) => ({ ...m, pct: changePct(m.closes_60m) }));
}

/** 거래량 막대의 위 끝: 95% 위치 값(값이 적으면 최대값). 0 이하만 있으면 1. */
export function volumeTop(values: number[]): number {
  const v = values.filter((x) => Number.isFinite(x) && x > 0).sort((a, b) => a - b);
  if (v.length === 0) return 1;
  return v[Math.min(v.length - 1, Math.floor(v.length * 0.95))];
}

/** 시장 폭: 60분 변동 방향별 마켓 수. */
export function breadth(rows: Row[]): { up: number; flat: number; down: number } {
  const out = { up: 0, flat: 0, down: 0 };
  for (const r of rows) out[direction(r.pct)] += 1;
  return out;
}

/** 60분 변동 분포. 급등·급락은 ±5% 이상, 상승·하락은 그 안쪽. */
export function moveBuckets(rows: Row[]): {
  surge: number;
  up: number;
  down: number;
  plunge: number;
} {
  const out = { surge: 0, up: 0, down: 0, plunge: 0 };
  for (const r of rows) {
    const d = direction(r.pct);
    if (d === "up") out[(r.pct ?? 0) >= 5 ? "surge" : "up"] += 1;
    else if (d === "down") out[(r.pct ?? 0) <= -5 ? "plunge" : "down"] += 1;
  }
  return out;
}

/** 분마다 "그 분 종가가 60분 첫 종가보다 높은 마켓 수". 종가 배열은 끝(마지막 분)에 맞춘다. */
export function upCountSeries(rows: Row[]): number[] {
  const n = Math.max(0, ...rows.map((r) => r.closes_60m?.length ?? 0));
  const out = new Array<number>(n).fill(0);
  for (const r of rows) {
    const c = r.closes_60m ?? [];
    const first = c.find((v) => v != null && Number.isFinite(v));
    if (first == null) continue;
    const off = n - c.length;
    c.forEach((v, i) => {
      if (v != null && v > first) out[off + i] += 1;
    });
  }
  return out;
}

/** 거래대금 상위 n개와 그 n개 합에서의 비중(0~1). */
export function topShare(rows: Row[], n: number): { row: Row; share: number }[] {
  const top = [...rows]
    .filter((r) => (r.notional_60m ?? 0) > 0)
    .sort((a, b) => (b.notional_60m ?? 0) - (a.notional_60m ?? 0))
    .slice(0, n);
  const sum = top.reduce((a, r) => a + (r.notional_60m ?? 0), 0);
  return top.map((row) => ({ row, share: sum ? (row.notional_60m ?? 0) / sum : 0 }));
}

/** 거래가 많은 마켓(거래대금 상위 pool개) 가운데 스프레드가 낮은 n개. */
export function lowSpread(rows: Row[], pool: number, n: number): Row[] {
  return [...rows]
    .filter((r) => r.spread_bps != null && (r.notional_60m ?? 0) > 0)
    .sort((a, b) => (b.notional_60m ?? 0) - (a.notional_60m ?? 0))
    .slice(0, pool)
    .sort((a, b) => (a.spread_bps ?? 0) - (b.spread_bps ?? 0))
    .slice(0, n);
}

/** 호가 불균형(분 끝)과 1~5호가 잔량 중 많은 쪽을 한 문장으로. 둘이 엇갈리면 "지만". */
export function bookSentence(imb: number, bid: number, ask: number): string {
  const v = `${imb >= 0 ? "+" : ""}${imb.toFixed(3)}`;
  const side = bid >= ask ? "매수" : "매도";
  const agree = imb >= 0 === bid >= ask;
  const head = imb >= 0 ? "0을 넘" : "0보다 낮";
  return agree
    ? `호가 불균형은 ${v}로 ${head}고, 1~5호가 잔량도 ${side} 쪽이 더 많아요.`
    : `호가 불균형은 ${v}로 ${head}지만, 1~5호가 잔량은 ${side} 쪽이 더 많아요.`;
}

export type RiskLevel = "high" | "mid" | "low" | "none";

/** 급변동 확률 구간(제안): 50% 이상 높음, 25% 이상 주의, 그 밑 낮음. 값이 없으면 none. */
export function riskLevel(p: number | null | undefined): RiskLevel {
  if (p == null || !Number.isFinite(p)) return "none";
  return p >= 0.5 ? "high" : p >= 0.25 ? "mid" : "low";
}

export const RISK_LABEL: Record<RiskLevel, string> = {
  high: "높음",
  mid: "주의",
  low: "낮음",
  none: "예측 없음",
};

/** 확률을 정수 %로. 값이 없으면 "-". */
export function formatRisk(p: number | null | undefined): string {
  return p == null || !Number.isFinite(p) ? "-" : `${Math.round(p * 100)}%`;
}
