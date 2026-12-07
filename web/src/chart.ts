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

function grade(
  lastIso: string | null | undefined,
  nowMs: number,
  ok: number,
  late: number,
): Freshness {
  if (!lastIso) return { seconds: null, level: "stale" };
  const s = Math.round((nowMs - Date.parse(lastIso)) / 1000);
  if (Number.isNaN(s)) return { seconds: null, level: "stale" };
  return { seconds: s, level: s <= ok ? "ok" : s <= late ? "late" : "stale" };
}

/** 현재가(실시간 경로, 2초 간격 복사, 09 M90): 1분 넘으면 늦음, 10분 넘으면 멈춤. */
export function freshness(lastIso: string | null | undefined, nowMs: number): Freshness {
  return grade(lastIso, nowMs, 60, 600);
}

/** 확정 1분 캔들: 평소 4~5분 늦게 옴(09 M72) → 7분 넘으면 늦음, 15분 넘으면 멈춤. */
export function candleFreshness(lastIso: string | null | undefined, nowMs: number): Freshness {
  return grade(lastIso, nowMs, 420, 900);
}

/** 몇 초 전·몇 분 전. 2분 안쪽은 초로 보인다. */
export function agoText(seconds: number | null): string {
  if (seconds == null) return "데이터 없음";
  const s = Math.max(0, seconds);
  return s < 120 ? `${s}초 전` : `${Math.round(s / 60)}분 전`;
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
