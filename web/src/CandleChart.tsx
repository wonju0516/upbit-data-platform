import { useState } from "react";
import { type Candle, formatPrice, kst, niceTicks, priceRange, scaleY } from "./chart";

const W = 720;
const H = 260;
const AXIS = 64;

export function CandleChart({ candles }: { candles: Candle[] }) {
  const [hover, setHover] = useState<number | null>(null);
  if (candles.length === 0) return <p className="empty">이 구간에 캔들이 없습니다.</p>;
  const range = priceRange(candles);
  const plotW = W - AXIS;
  const step = plotW / candles.length;
  const body = Math.max(1, Math.min(8, step * 0.6));
  const y = (v: number) => scaleY(v, range, H);
  const h = hover == null ? null : candles[hover];

  return (
    <figure className="chart">
      <svg
        viewBox={`0 0 ${W} ${H + 20}`}
        role="img"
        aria-label="1분 캔들 차트"
        onMouseLeave={() => setHover(null)}
        onMouseMove={(e) => {
          const box = e.currentTarget.getBoundingClientRect();
          const x = ((e.clientX - box.left) / box.width) * W;
          const i = Math.floor(x / step);
          setHover(i >= 0 && i < candles.length ? i : null);
        }}
      >
        {niceTicks(range[0], range[1]).map((t) => (
          <g key={t}>
            <line className="grid" x1={0} x2={plotW} y1={y(t)} y2={y(t)} />
            <text className="tick" x={plotW + 6} y={y(t) + 4}>
              {formatPrice(t)}
            </text>
          </g>
        ))}
        <g className="reveal">
          {candles.map((c, i) => {
            const x = i * step + step / 2;
            const up = c.close >= c.open;
            const top = y(Math.max(c.open, c.close));
            return (
              <g
                key={c.minute_start}
                className={up ? "up" : "down"}
                opacity={c.is_filled ? 0.35 : 1}
              >
                <line x1={x} x2={x} y1={y(c.high)} y2={y(c.low)} />
                <rect
                  x={x - body / 2}
                  y={top}
                  width={body}
                  height={Math.max(1, y(Math.min(c.open, c.close)) - top)}
                  rx={1}
                />
              </g>
            );
          })}
        </g>
        {hover != null && (
          <line
            className="cross"
            x1={hover * step + step / 2}
            x2={hover * step + step / 2}
            y1={0}
            y2={H}
          />
        )}
        <text className="tick" x={0} y={H + 16}>
          {kst(candles[0].minute_start)}
        </text>
        <text className="tick" x={plotW} y={H + 16} textAnchor="end">
          {kst(candles[candles.length - 1].minute_start)}
        </text>
      </svg>
      <figcaption>
        {h ? (
          <>
            {kst(h.minute_start)} · 시 {formatPrice(h.open)} · 고 {formatPrice(h.high)} · 저{" "}
            {formatPrice(h.low)} · 종 {formatPrice(h.close)} · 체결 {h.trade_count}건
            {h.is_filled && " · 체결 없음(앞 종가로 채움)"}
            {h.has_gap && " · 수집 공백 포함"}
          </>
        ) : (
          "차트 위에 올리면 그 분의 값이 보입니다. 흐린 캔들은 체결이 없던 분입니다."
        )}
      </figcaption>
    </figure>
  );
}
