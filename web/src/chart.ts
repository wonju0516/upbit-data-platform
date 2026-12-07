// 차트·표시용 순수 함수. 화면 컴포넌트와 나눠 테스트한다.

export type Candle = {
  minute_start: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  /** 그 분 거래대금(원) */
  notional: number;
  trade_count: number;
  is_filled: boolean;
  has_gap: boolean;
};

/** 캔들 전체의 [최저, 최고]에 위아래 여유를 둔다. 값이 하나뿐이면 ±1%. */
export function priceRange(candles: Candle[]): [number, number] {
  if (candles.length === 0) return [0, 1];
  let lo = Infinity;
  let hi = -Infinity;
  for (const c of candles) {
    lo = Math.min(lo, c.low);
    hi = Math.max(hi, c.high);
  }
  if (hi === lo) {
    const d = Math.abs(lo) * 0.01 || 1;
    return [lo - d, hi + d];
  }
  const pad = (hi - lo) * 0.05;
  return [lo - pad, hi + pad];
}

/** 값 → 세로 픽셀(위가 큰 값). */
export function scaleY(v: number, [lo, hi]: [number, number], height: number): number {
  return height - ((v - lo) / (hi - lo)) * height;
}

/** 1·2·5 단위로 떨어지는 눈금 n개 안팎. */
export function niceTicks(lo: number, hi: number, n = 4): number[] {
  if (!(hi > lo)) return [lo];
  const raw = (hi - lo) / n;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let v = Math.ceil(lo / step) * step; v <= hi + step * 1e-9; v += step) {
    out.push(Number(v.toPrecision(12)));
  }
  return out;
}

/** 업비트 화면처럼: 1,000 이상은 정수, 1 이상은 소수 둘째, 그 아래는 유효숫자 4자리. */
export function formatPrice(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "-";
  if (Math.abs(v) >= 1000) return Math.round(v).toLocaleString("ko-KR");
  if (Math.abs(v) >= 1) return v.toLocaleString("ko-KR", { maximumFractionDigits: 2 });
  return Number(v.toPrecision(4)).toString();
}

export type Freshness = { seconds: number | null; level: "ok" | "late" | "stale" };

/** 마지막 분이 지금보다 얼마나 늦었나. Gold 지연(약 2분)+복사 주기(1분)를 넘으면 늦음. */
export function freshness(lastIso: string | null | undefined, nowMs: number): Freshness {
  if (!lastIso) return { seconds: null, level: "stale" };
  const s = Math.round((nowMs - Date.parse(lastIso)) / 1000);
  if (Number.isNaN(s)) return { seconds: null, level: "stale" };
  return { seconds: s, level: s <= 240 ? "ok" : s <= 900 ? "late" : "stale" };
}

const KST = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});

export function kst(iso: string | null | undefined): string {
  return iso ? KST.format(new Date(iso)) : "-";
}
