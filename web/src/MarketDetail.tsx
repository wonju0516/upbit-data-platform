import { useState } from "react";
import { api } from "./api";
import type { Shared } from "./App";
import { CandleChart } from "./CandleChart";
import { candleFreshness, formatPrice, kst } from "./chart";
import { bookSentence, changePct, formatKrwShort, formatRisk } from "./market";
import { AreaChart, Card, CardHead, Change, Coin, Flash, RiskChip, Seg, Star } from "./ui";
import { usePoll } from "./usePoll";

const UNITS = [
  [1, "1분"],
  [5, "5분"],
  [15, "15분"],
  [30, "30분"],
] as const;
/** 어떤 봉이든 120개(1분봉 2시간, 30분봉 60시간) */
const BARS = 120;

export function MarketDetail(s: Shared & { market: string }) {
  const [unit, setUnit] = useState<(typeof UNITS)[number][0]>(1);
  const every = s.settings.refreshSec * 1000;
  const candles = usePoll(
    () => (unit === 1 ? api.candles(s.market, BARS) : api.bars(s.market, unit, BARS)),
    `${s.market}/${unit}`,
    every,
  );
  const ob = usePoll(() => api.orderbook(s.market, 60), s.market, every);
  const risk = usePoll(() => api.risk(s.market, 120), s.market, every);
  const m = s.markets.find((x) => x.market === s.market);
  const pct = changePct(m?.closes_60m);
  const f = candleFreshness(m?.last_minute, s.now);
  const ago = f.seconds == null ? null : Math.max(0, Math.round(f.seconds / 60));
  const last = ob.data?.at(-1);
  const fav = s.settings.favorites.includes(s.market);
  const bid = last?.bid_size_l1_5_close ?? null;
  const ask = last?.ask_size_l1_5_close ?? null;
  const bidShare = bid != null && ask != null && bid + ask > 0 ? bid / (bid + ask) : null;

  return (
    <>
      <div className="head rise detail-head">
        <div className="detail-title">
          <Coin market={s.market} size="big" />
          <div>
            <h1>
              {m?.korean_name ?? s.market}{" "}
              <Star on={fav} market={s.market} onToggle={() => s.toggleFav(s.market)} />
            </h1>
            <p className="sub meta">
              <span>{s.market}</span>
              <span className={f.level === "ok" ? "" : "late-text"}>
                확정 캔들 {kst(m?.last_minute)}
                {ago != null && ` (${ago}분 전)`}
              </span>
            </p>
          </div>
        </div>
        <div className="detail-price">
          <span className="big">
            <Flash value={m?.close ?? null}>{formatPrice(m?.close)}</Flash>
            <small>원</small>
          </span>
          <div>
            <Change pct={pct} /> <span className="mut">최근 60분</span>
          </div>
        </div>
      </div>
      {!m && !s.loading && <p className="error">목록에 없는 마켓입니다.</p>}

      <Card delay={0.05}>
        {/* 거래소 차트처럼 봉 단위 버튼이 곧 제목 역할(따로 'n분봉' 제목을 두지 않음) */}
        <div className="chart-bar">
          <h2 className="sr-only">가격 차트</h2>
          <Seg label="봉 단위" value={unit} options={UNITS} onChange={setUnit} />
        </div>
        {candles.loading ? (
          <p className="empty">캔들을 불러오는 중…</p>
        ) : (
          <CandleChart key={unit} candles={candles.data ?? []} unit={unit} />
        )}
        {candles.error && <p className="error">캔들 갱신 실패: {candles.error}</p>}
      </Card>

      <Card delay={0.1}>
        <CardHead
          title="다음 5분 급변동 확률"
          sub="다음 5분 안에 평소보다 크게 움직일 확률이에요. 1분마다 새로 계산해요."
        >
          <RiskChip p={m?.risk_prob} />
        </CardHead>
        {risk.loading ? (
          <p className="empty">예측을 불러오는 중…</p>
        ) : (risk.data ?? []).length === 0 ? (
          <p className="empty">
            이 마켓은 예측이 없어요. 거래대금 상위 마켓만 예측하고, 스테이블코인은 빼요.
          </p>
        ) : (
          <>
            <AreaChart
              values={(risk.data ?? []).map((r) => r.prob * 100)}
              color="var(--up)"
              label="급변동 확률 추이(%)"
              digits={0}
            />
            <p className="mut">
              마지막 예측은 {kst(risk.data?.at(-1)?.minute_start)} 기준{" "}
              {formatRisk(risk.data?.at(-1)?.prob)}입니다. 투자 조언이 아니에요.
            </p>
          </>
        )}
        {risk.error && <p className="error">예측 갱신 실패: {risk.error}</p>}
      </Card>

      <div className="grid2 g-half">
        <Card delay={0.15}>
          <CardHead
            title="호가 스프레드"
            sub="최근 60분, 1분 평균(bps). 낮을수록 거래 비용이 적어요."
          />
          <AreaChart
            values={(ob.data ?? []).map((o) => o.spread_bps_avg)}
            color="var(--dn)"
            label="호가 스프레드 추이"
          />
        </Card>
        <Card delay={0.2}>
          <CardHead
            title="호가 불균형"
            sub="최근 60분, 각 분의 끝 값. 0보다 크면 매수 잔량이 더 많아요."
          />
          <AreaChart
            values={(ob.data ?? []).map((o) => o.imbalance_close)}
            color="var(--c3)"
            label="호가 불균형 추이"
            center
          />
        </Card>
      </div>

      <div className="grid2 g-summary">
        <Card delay={0.26}>
          <CardHead title="최근 분 요약" sub="마지막 분 기준" />
          {ob.loading ? (
            <p className="empty">호가 요약을 불러오는 중…</p>
          ) : !last ? (
            <p className="empty">{ob.error ?? "최근 호가 요약이 없습니다."}</p>
          ) : (
            <dl className="kv kv2">
              {(
                [
                  ["스프레드 (1분 평균)", `${last.spread_bps_avg?.toFixed(2) ?? "-"} bps`],
                  ["호가 불균형 (분 끝)", last.imbalance_close?.toFixed(3) ?? "-"],
                  ["그 분 스냅샷 수", String(last.snapshot_count)],
                  ["마지막 호가 수신", kst(last.last_event_at)],
                  ["최근 60분 거래대금", `${formatKrwShort(m?.notional_60m)}원`],
                  [
                    "유의 종목",
                    m?.is_warning ? `예 (${m.caution_flags.join(", ") || "사유 없음"})` : "아니오",
                  ],
                ] as [string, string][]
              ).map(([k, v]) => (
                <div key={k}>
                  <dt>{k}</dt>
                  <dd>{v}</dd>
                </div>
              ))}
            </dl>
          )}
        </Card>
        <Card delay={0.32}>
          <CardHead title="1~5호가 잔량" sub="마지막 분 기준 매수·매도 잔량" />
          {bidShare == null || bid == null || ask == null ? (
            <p className="empty">잔량 값이 없습니다.</p>
          ) : (
            <>
              <div className="book-head">
                <span className="dn">매수 {formatPrice(bid)}</span>
                <span className="up">매도 {formatPrice(ask)}</span>
              </div>
              <div className="book-bar" aria-hidden="true">
                <i
                  className="growX"
                  style={{ width: `${bidShare * 100}%`, background: "var(--dn)" }}
                />
                <i
                  className="growX"
                  style={{ width: `${(1 - bidShare) * 100}%`, background: "var(--up)" }}
                />
              </div>
              {last?.imbalance_close != null && (
                <p className="note-box">{bookSentence(last.imbalance_close, bid, ask)}</p>
              )}
            </>
          )}
        </Card>
      </div>
    </>
  );
}
