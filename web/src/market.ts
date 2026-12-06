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
