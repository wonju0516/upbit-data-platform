// 여러 화면이 같이 쓰는 작은 조각.
import { type CSSProperties, type ReactNode, useId } from "react";
import { direction, formatChange, sparkPath } from "./market";

export function Change({ pct }: { pct: number | null }) {
  return <span className={`num tone-${direction(pct)}`}>{formatChange(pct)}</span>;
}

export function Spark(props: {
  values: (number | null)[] | null;
  pct: number | null;
  w?: number;
  h?: number;
}) {
  const w = props.w ?? 80;
  const h = props.h ?? 28;
  const d = sparkPath(props.values, w, h, 3);
  return (
    <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} fill="none" aria-hidden="true">
      {d && <path d={d} className={`spark tone-${direction(props.pct)}`} />}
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
      {props.on ? "★" : "☆"}
    </button>
  );
}

/** 글래스 카드. delay는 rise 애니메이션 순서(초). */
export function Card(props: {
  children: ReactNode;
  className?: string;
  delay?: number;
  style?: CSSProperties;
}) {
  return (
    <section
      className={`glass rise ${props.className ?? ""}`}
      style={{ animationDelay: `${props.delay ?? 0}s`, ...props.style }}
    >
      {props.children}
    </section>
  );
}

export function CardHead(props: { title: string; sub?: string; children?: ReactNode }) {
  return (
    <div className="card-head">
      <div>
        <h2>{props.title}</h2>
        {props.sub && <p className="sub">{props.sub}</p>}
      </div>
      {props.children}
    </div>
  );
}

/** 선 + 아래 채움. 왼쪽에서 그려지듯 나타난다(reveal). */
export function AreaLine(props: { values: (number | null)[]; label: string; height?: number }) {
  const W = 520;
  const H = props.height ?? 160;
  const id = useId();
  const d = sparkPath(props.values, W, H, 10);
  if (!d) return <p className="empty">그릴 값이 없습니다.</p>;
  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      preserveAspectRatio="none"
      className="area"
      role="img"
      aria-label={props.label}
    >
      <defs>
        <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0" stopColor="var(--accent)" stopOpacity="0.35" />
          <stop offset="1" stopColor="var(--accent)" stopOpacity="0" />
        </linearGradient>
      </defs>
      {[0.25, 0.5, 0.75].map((f) => (
        <line key={f} className="grid" x1={0} x2={W} y1={H * f} y2={H * f} />
      ))}
      <g className="reveal">
        <path d={`${d} L${W} ${H} L0 ${H} Z`} fill={`url(#${id})`} />
        <path d={d} className="line" />
      </g>
    </svg>
  );
}
