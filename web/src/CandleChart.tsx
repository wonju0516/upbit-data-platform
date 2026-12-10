import { useState } from "react";
import { type Candle, formatPrice, kst, niceTicks, priceRange, scaleY } from "./chart";
import { formatKrwShort, volumeTop } from "./market";

const W = 1000;
const H = 300;
const VH = 60;

/** n분 캔들 + 거래량 막대 + 오른쪽 가격 눈금 + 올리면 그 봉 값(시안 Nb-Detail). */
export function CandleChart({
  candles,
  height = H,
  unit = 1,
}: {
  candles: Candle[];
  height?: number;
  /** 봉 크기(분) */
  unit?: number;
}) {
  const [hover, setHover] = useState<number | null>(null);
  if (candles.length === 0) return <p className="empty">이 구간에 캔들이 없습니다.</p>;
  const range = priceRange(candles);
  const step = W / candles.length;
  const body = Math.max(1.5, Math.min(9, step * 0.6));
  const y = (v: number) => scaleY(v, range, height);
  // 한두 분의 큰 거래가 막대 높이를 다 차지하지 않게 95% 값을 위 끝으로(넘는 막대는 꽉 참)
  const maxVol = volumeTop(candles.map((c) => c.notional ?? c.volume * c.close));
  const h = hover == null ? null : candles[hover];
  const ticks = niceTicks(range[0], range[1], 7);
  const xs = [0, 0.25, 0.5, 0.75, 1].map((f) =>
    Math.min(candles.length - 1, Math.round(f * (candles.length - 1))),
  );
  const left = hover == null ? 0 : ((hover + 0.5) / candles.length) * 100;

  return (
    <div className="candle">
      <div className="candle-plot">
        <div
          className="candle-area"
          onMouseLeave={() => setHover(null)}
          onMouseMove={(e) => {
            const box = e.currentTarget.getBoundingClientRect();
            const i = Math.floor(((e.clientX - box.left) / box.width) * candles.length);
            setHover(i >= 0 && i < candles.length ? i : null);
          }}
        >
          <svg
            viewBox={`0 0 ${W} ${height}`}
            preserveAspectRatio="none"
            style={{ width: "100%", height, display: "block" }}
            role="img"
            aria-label={`${unit}분 캔들 차트`}
          >
            {ticks.map((t) => (
              <line
                key={t}
                x1={0}
                x2={W}
                y1={y(t)}
                y2={y(t)}
                stroke="rgba(170,190,255,0.08)"
                vectorEffect="non-scaling-stroke"
              />
            ))}
            <g className="reveal">
              {candles.map((c, i) => {
                const x = i * step + step / 2;
                if (c.is_filled) {
                  // 체결 없는 분: 앞 종가로 채운 흐린 가로선
                  return (
                    <line
                      key={c.minute_start}
                      x1={x - body / 2}
                      x2={x + body / 2}
                      y1={y(c.close)}
                      y2={y(c.close)}
                      stroke="var(--muted)"
                      strokeOpacity=".5"
                      strokeWidth="1.5"
                      vectorEffect="non-scaling-stroke"
                    />
                  );
                }
                const up = c.close >= c.open;
                const color = up ? "var(--up)" : "var(--dn)";
                const top = y(Math.max(c.open, c.close));
                return (
                  <g key={c.minute_start}>
                    <line
                      x1={x}
                      x2={x}
                      y1={y(c.high)}
                      y2={y(c.low)}
                      stroke={color}
                      strokeWidth="1.2"
                      vectorEffect="non-scaling-stroke"
                    />
                    <rect
                      x={x - body / 2}
                      y={top}
                      width={body}
                      height={Math.max(1.5, y(Math.min(c.open, c.close)) - top)}
                      fill={color}
                      rx="1"
                    />
                  </g>
                );
              })}
            </g>
            {hover != null && (
              <line
                x1={hover * step + step / 2}
                x2={hover * step + step / 2}
                y1={0}
                y2={height}
                stroke="rgba(170,190,255,.35)"
                strokeDasharray="3 4"
                vectorEffect="non-scaling-stroke"
              />
            )}
          </svg>
          <svg
            viewBox={`0 0 ${W} ${VH}`}
            preserveAspectRatio="none"
            className="vol"
            aria-hidden="true"
          >
            <g className="growY">
              {candles.map((c, i) => {
                const v = c.notional ?? c.volume * c.close;
                const bh = Math.min(1, v / maxVol) * (VH - 4);
                return (
                  <rect
                    key={c.minute_start}
                    x={i * step + (step - body) / 2}
                    y={VH - bh}
                    width={body}
                    height={bh}
                    fill={c.close >= c.open ? "var(--up)" : "var(--dn)"}
                    fillOpacity=".4"
                  />
                );
              })}
            </g>
          </svg>
          {h && (
            <div
              className="tip glass"
              style={left > 60 ? { right: `${100 - left + 2}%` } : { left: `${left + 2}%` }}
              role="status"
            >
              <b>{kst(h.minute_start)}</b>
              <dl>
                <dt>시가</dt>
                <dd>{formatPrice(h.open)}</dd>
                <dt>고가</dt>
                <dd>{formatPrice(h.high)}</dd>
                <dt>저가</dt>
                <dd>{formatPrice(h.low)}</dd>
                <dt>종가</dt>
                <dd>{formatPrice(h.close)}</dd>
                <dt>거래대금</dt>
                <dd>{formatKrwShort(h.notional)}원</dd>
              </dl>
              {unit > 1 && <small>{unit}분봉, 시작 시각 기준</small>}
              {h.is_filled && <small>체결 없음(앞 종가로 채움)</small>}
              {h.has_gap && <small>수집 공백 포함</small>}
            </div>
          )}
        </div>
        <div className="mut y-axis" style={{ height }} aria-hidden="true">
          {ticks.map((t) => (
            <span key={t} style={{ top: `${(y(t) / height) * 100}%` }}>
              {formatPrice(t)}
            </span>
          ))}
        </div>
      </div>
      <div className="mut x-axis">
        {xs.map((i, k) => (
          <span key={k}>{kst(candles[i].minute_start).slice(k === 0 || unit >= 15 ? 0 : -5)}</span>
        ))}
      </div>
      <div className="lgd">
        <span>
          <i style={{ background: "var(--up)" }} />
          상승 캔들
        </span>
        <span>
          <i style={{ background: "var(--dn)" }} />
          하락 캔들
        </span>
        <span>
          <i style={{ background: "var(--muted)", borderRadius: 2, height: 2, width: 10 }} />
          {unit === 1 ? "체결 없는 분" : "체결 없는 봉"}
        </span>
      </div>
    </div>
  );
}
