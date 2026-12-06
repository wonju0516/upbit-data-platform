import { useState } from "react";
import { api } from "./api";
import type { Shared } from "./App";
import { CandleChart } from "./CandleChart";
import { formatPrice, freshness, kst } from "./chart";
import { changePct, formatKrwShort } from "./market";
import { href } from "./route";
import { AreaLine, Card, CardHead, Change, Star } from "./ui";
import { usePoll } from "./usePoll";

const SPANS = [60, 120, 240] as const;

export function MarketDetail(s: Shared & { market: string }) {
  const [span, setSpan] = useState<(typeof SPANS)[number]>(120);
  const every = s.settings.refreshSec * 1000;
  const candles = usePoll(() => api.candles(s.market, span), `${s.market}/${span}`, every);
  const ob = usePoll(() => api.orderbook(s.market, 60), s.market, every);
  const m = s.markets.find((x) => x.market === s.market);
  const pct = changePct(m?.closes_60m);
  const f = freshness(m?.last_minute, s.now);
  const last = ob.data?.[ob.data.length - 1];
  const fav = s.settings.favorites.includes(s.market);

  return (
    <>
      <header className="page-head rise">
        <div>
          <p className="sub">
            <a href={href({ page: "markets" })}>마켓 목록</a> · {s.market}
          </p>
          <h1>
            {m?.korean_name ?? s.market}{" "}
            <Star on={fav} market={s.market} onToggle={() => s.toggleFav(s.market)} />
          </h1>
        </div>
        <div className="right">
          <div className="num price-big">{formatPrice(m?.close)}원</div>
          <div>
            <Change pct={pct} /> <span className="sub">최근 60분</span>
          </div>
          <div className={`fresh ${f.level}`}>
            마지막 분 {kst(m?.last_minute)}
            {f.seconds != null && ` · ${Math.max(0, Math.round(f.seconds / 60))}분 전`}
          </div>
        </div>
      </header>
      {!m && !s.loading && <p className="error">목록에 없는 마켓입니다.</p>}

      <Card delay={0.1}>
        <CardHead title="1분 캔들" sub="흐린 캔들은 체결이 없던 분(앞 종가로 채움)입니다">
          <div className="seg" role="group" aria-label="차트 구간">
            {SPANS.map((v) => (
              <button type="button" key={v} aria-pressed={span === v} onClick={() => setSpan(v)}>
                {v}분
              </button>
            ))}
          </div>
        </CardHead>
        {candles.loading ? (
          <p className="empty">캔들을 불러오는 중…</p>
        ) : (
          <CandleChart key={span} candles={candles.data ?? []} />
        )}
        {candles.error && <p className="error">캔들 갱신 실패: {candles.error}</p>}
      </Card>

      <div className="split">
        <Card className="half" delay={0.2}>
          <CardHead
            title="호가 스프레드"
            sub="최근 60분 · 1분 평균(bps). 작을수록 사고팔기 쉬운 상태"
          />
          <AreaLine
            values={(ob.data ?? []).map((o) => o.spread_bps_avg)}
            label="호가 스프레드 추이"
            height={140}
          />
        </Card>
        <Card className="half" delay={0.27}>
          <CardHead title="호가 불균형" sub="최근 60분 · 분 끝 값. +면 매수 잔량이 많음" />
          <AreaLine
            values={(ob.data ?? []).map((o) => o.imbalance_close)}
            label="호가 불균형 추이"
            height={140}
          />
        </Card>
      </div>

      <Card delay={0.34}>
        <CardHead title="최근 분 요약" />
        {ob.loading ? (
          <p className="empty">호가 요약을 불러오는 중…</p>
        ) : !last ? (
          <p className="empty">{ob.error ?? "최근 호가 요약이 없습니다."}</p>
        ) : (
          <dl className="facts cols">
            {(
              [
                ["스프레드 (1분 평균)", `${last.spread_bps_avg?.toFixed(2) ?? "-"} bps`],
                ["호가 불균형 (분 끝)", last.imbalance_close?.toFixed(3) ?? "-"],
                ["매수 잔량 1~5호가", formatPrice(last.bid_size_l1_5_close)],
                ["매도 잔량 1~5호가", formatPrice(last.ask_size_l1_5_close)],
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
                <dd className="num">{v}</dd>
              </div>
            ))}
          </dl>
        )}
      </Card>
    </>
  );
}
