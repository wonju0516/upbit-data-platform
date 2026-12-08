// 여러 화면이 같이 쓰는 작은 조각. 모양은 tokens.css(시안) 클래스를 쓴다.
import { type CSSProperties, type ReactNode, useId, useState } from "react";
import { coinMark, coinTone } from "./coin";
import { direction, formatChange, formatRisk, RISK_LABEL, riskLevel, sparkPath } from "./market";

/** 시안의 선 아이콘(24칸, 선 1.8). */
const ICONS = {
  pulse: "M3 12h4l2-6 4 12 2-6h6",
  grid: "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
  chart: "M3 3v18h18M7 15l4-4 3 3 5-6",
  star: "M12 3.5l2.6 5.4 5.9.8-4.3 4.1 1 5.8L12 16.8l-5.2 2.8 1-5.8-4.3-4.1 5.9-.8z",
  sliders: "M4 6h9M19 6h1M4 12h3M13 12h7M4 18h11M21 18h-1M16 4v4M10 10v4M18 16v4",
  panel: "M3 4h18v16H3zM9 4v16",
  search: "M11 4a7 7 0 1 0 0 14 7 7 0 1 0 0-14zM20 20l-3.5-3.5",
  plus: "M12 5v14M5 12h14",
  arrow: "M5 12h14M13 6l6 6-6 6",
  refresh: "M20 11a8 8 0 0 0-14.9-3M4 4v4h4M4 13a8 8 0 0 0 14.9 3M20 20v-4h-4",
  up: "M7 17L17 7M9 7h8v8",
  down: "M7 7l10 10M17 9v8H9",
  layers: "M12 3l9 5-9 5-9-5zM3 13l9 5 9-5",
  reset: "M3 12a9 9 0 1 0 3-6.7M3 4v5h5",
  x: "M6 6l12 12M18 6L6 18",
  chev: "M6 9l6 6 6-6",
} as const;

export type IconName = keyof typeof ICONS;

export function Icon({ name, size = 18 }: { name: IconName; size?: number }) {
  return (
    <svg
      className="ico"
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.8"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d={ICONS[name]} />
    </svg>
  );
}

/** 변동 칩. 색만으로 구분하지 않게 ▲▼를 함께 쓴다. */
export function Change({ pct, style }: { pct: number | null; style?: CSSProperties }) {
  const d = direction(pct);
  const cls = { up: "up", down: "dn", flat: "fl" }[d];
  return (
    <span className={`chip ${cls}`} style={style}>
      {formatChange(pct)}
    </span>
  );
}

export function Spark(props: {
  values: (number | null)[] | null;
  pct: number | null;
  w?: number;
  h?: number;
}) {
  const w = props.w ?? 88;
  const h = props.h ?? 26;
  const d = sparkPath(props.values, w, h, 3);
  const c = { up: "var(--up)", down: "var(--dn)", flat: "var(--muted)" }[direction(props.pct)];
  return (
    <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} fill="none" aria-hidden="true">
      {d && (
        <path
          className="sweep"
          d={d}
          stroke={c}
          strokeWidth="1.6"
          strokeLinejoin="round"
          strokeLinecap="round"
          pathLength={400}
        />
      )}
    </svg>
  );
}

/** 카드 안의 작은 선 + 채움(통계 카드용). */
export function MiniArea(props: { values: (number | null)[]; color: string; label?: string }) {
  const id = useId();
  const W = 160;
  const H = 46;
  const d = sparkPath(props.values, W, H, 4);
  if (!d) return <div style={{ height: H }} />;
  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      preserveAspectRatio="none"
      style={{ width: "100%", height: H }}
      aria-hidden="true"
    >
      <defs>
        <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0" stopColor={props.color} stopOpacity=".35" />
          <stop offset="1" stopColor={props.color} stopOpacity="0" />
        </linearGradient>
      </defs>
      <path d={`${d} L${W} ${H} L0 ${H}Z`} fill={`url(#${id})`} />
      <path
        className="sweep"
        d={d}
        fill="none"
        stroke={props.color}
        strokeWidth="1.8"
        strokeLinecap="round"
        strokeLinejoin="round"
        pathLength={400}
        vectorEffect="non-scaling-stroke"
      />
    </svg>
  );
}

export function Star(props: { on: boolean; market: string; onToggle: () => void }) {
  return (
    <button
      type="button"
      className={`star${props.on ? " on" : ""}`}
      aria-pressed={props.on}
      aria-label={`${props.market} 관심 마켓${props.on ? "에서 빼기" : "에 넣기"}`}
      onClick={(e) => {
        e.stopPropagation();
        e.preventDefault();
        props.onToggle();
      }}
    >
      <svg width="18" height="18" viewBox="0 0 24 24" aria-hidden="true">
        <path
          d={ICONS.star}
          fill={props.on ? "currentColor" : "none"}
          stroke="currentColor"
          strokeWidth="1.8"
          strokeLinejoin="round"
        />
      </svg>
    </button>
  );
}

/** 마켓 아이콘(코드 글자 두 개). 새로 상장돼도 코드만 있으면 생긴다. */
export function Coin({ market, size }: { market: string; size?: "big" }) {
  if (size === "big") {
    return (
      <div className="mark coin-big" aria-hidden="true">
        {coinMark(market)}
      </div>
    );
  }
  const t = coinTone(market);
  return (
    <span className="t" style={{ background: t.bg, color: t.fg }} aria-hidden="true">
      {coinMark(market)}
    </span>
  );
}

/** 마켓 이름 칸: 아이콘 + 한글 이름(유의) + 코드 */
export function MarketName(props: { market: string; name: string; warning: boolean }) {
  return (
    <div className="nm">
      <Coin market={props.market} />
      <div>
        <b>
          {props.name}
          {props.warning && (
            <span className="chip wn" style={{ marginLeft: 6 }}>
              유의
            </span>
          )}
        </b>
        <small>{props.market}</small>
      </div>
    </div>
  );
}

/**
 * 값이 바뀌면 그 칸만 한 번 번쩍인다(tkU 상승·tkD 하락). 처음 그릴 때는 번쩍이지 않는다.
 * 앞 값은 렌더 중에 비교한다(React의 "앞 렌더 값 저장" 방식).
 */
export function Flash({ value, children }: { value: number | null; children: ReactNode }) {
  const [prev, setPrev] = useState(value);
  const [tick, setTick] = useState<{ dir: "U" | "D"; n: number } | null>(null);
  if (value !== prev) {
    setPrev(value);
    if (prev != null && value != null) {
      setTick({ dir: value > prev ? "U" : "D", n: (tick?.n ?? 0) + 1 });
    }
  }
  return (
    <span
      key={tick?.n ?? 0}
      className={`px${tick ? ` tk${tick.dir}` : ""}`}
      onAnimationEnd={() => setTick(null)}
    >
      {children}
    </span>
  );
}

/** 글래스 카드. delay는 rise 순서(초). */
export function Card(props: {
  children: ReactNode;
  className?: string;
  delay?: number;
  style?: CSSProperties;
}) {
  return (
    <article
      className={`glass card rise ${props.className ?? ""}`}
      style={{ "--d": `${props.delay ?? 0}s`, ...props.style } as CSSProperties}
    >
      {props.children}
    </article>
  );
}

export function CardHead(props: { title: string; sub?: string; children?: ReactNode }) {
  return (
    <div className="ch">
      <div>
        <h2>{props.title}</h2>
        {props.sub && <p className="s">{props.sub}</p>}
      </div>
      {props.children}
    </div>
  );
}

/** 선택 버튼 묶음(시안 .seg). */
export function Seg<T extends string | number>(props: {
  label: string;
  value: T;
  options: readonly (readonly [T, ReactNode])[];
  onChange: (v: T) => void;
}) {
  return (
    <div className="seg" role="group" aria-label={props.label}>
      {props.options.map(([v, text]) => (
        <button
          type="button"
          key={String(v)}
          className={props.value === v ? "on" : undefined}
          aria-pressed={props.value === v}
          onClick={() => props.onChange(v)}
        >
          {text}
        </button>
      ))}
    </div>
  );
}

/**
 * 영역 차트(왼쪽→오른쪽 reveal). center면 0을 가운데 두고 위아래 같은 폭(호가 불균형).
 * 오른쪽에 위·가운데·아래 눈금 값을 쓴다.
 */
export function AreaChart(props: {
  values: (number | null)[];
  color: string;
  label: string;
  center?: boolean;
  digits?: number;
}) {
  const id = useId();
  const W = 500;
  const H = 150;
  const pad = 17;
  const vals = props.values.filter((v): v is number => v != null && Number.isFinite(v));
  if (vals.length < 2) return <p className="empty">그릴 값이 없습니다.</p>;
  let lo = Math.min(...vals);
  let hi = Math.max(...vals);
  if (props.center) {
    const a = Math.max(Math.abs(lo), Math.abs(hi)) || 1;
    lo = -a;
    hi = a;
  }
  // 눈금 값과 선이 같은 척도가 되게 lo·hi로 직접 그린다
  const n = props.values.length;
  const sx = W / Math.max(1, n - 1);
  const y = (v: number) => pad + (hi === lo ? 0.5 : 1 - (v - lo) / (hi - lo)) * (H - 2 * pad);
  const d = props.values
    .map((v, i) => [i, v] as const)
    .filter((p): p is readonly [number, number] => p[1] != null && Number.isFinite(p[1]))
    .map(([i, v], k) => `${k ? "L" : "M"}${(i * sx).toFixed(1)} ${y(v).toFixed(1)}`)
    .join(" ");
  const mid = (lo + hi) / 2;
  const f = (v: number) => {
    const s = v.toFixed(props.digits ?? 1);
    return props.center && v > 0 ? `+${s}` : s.replace("-", "−");
  };
  return (
    <div className="area-wrap">
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="none"
        className="area"
        role="img"
        aria-label={props.label}
      >
        <defs>
          <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stopColor={props.color} stopOpacity=".32" />
            <stop offset="1" stopColor={props.color} stopOpacity="0" />
          </linearGradient>
        </defs>
        <line
          x1="0"
          x2={W}
          y1={y(mid)}
          y2={y(mid)}
          stroke={props.center ? "rgba(170,190,255,0.2)" : "rgba(170,190,255,0.12)"}
          strokeDasharray={props.center ? undefined : "2 6"}
          vectorEffect="non-scaling-stroke"
        />
        <g className="reveal">
          <path d={`${d} L${W} ${H} L0 ${H}Z`} fill={`url(#${id})`} />
          <path
            d={d}
            fill="none"
            stroke={props.color}
            strokeWidth="1.8"
            strokeLinejoin="round"
            vectorEffect="non-scaling-stroke"
          />
        </g>
      </svg>
      <div className="mut area-axis">
        <span>{f(hi)}</span>
        <span>{props.center ? "0" : f(mid)}</span>
        <span>{f(lo)}</span>
      </div>
    </div>
  );
}

const RISK_CHIP = { high: "red", mid: "wn", low: "fl", none: "fl" } as const;

/** 다음 5분 급변동 확률 칩: "83% 높음". 색만으로 구분하지 않게 글자를 함께 쓴다. */
export function RiskChip({ p }: { p: number | null | undefined }) {
  const lv = riskLevel(p);
  return (
    <span className={`chip ${RISK_CHIP[lv]}`} title="다음 5분 안에 급변동이 올 확률(모델 예측)">
      {lv === "none" ? RISK_LABEL.none : `${formatRisk(p)} ${RISK_LABEL[lv]}`}
    </span>
  );
}
