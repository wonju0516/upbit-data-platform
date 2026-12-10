import { type CSSProperties, useMemo, useState } from "react";
import { api } from "./api";
import type { Shared } from "./App";
import { CandleChart } from "./CandleChart";
import { formatPrice, freshness, kst } from "./chart";
import {
  breadth,
  formatKrwShort,
  lowSpread,
  moveBuckets,
  type Row,
  topShare,
  upCountSeries,
  withChange,
} from "./market";
import { href } from "./route";
import { Card, CardHead, Change, Flash, Icon, MarketName, MiniArea, Seg, Spark } from "./ui";
import { usePoll } from "./usePoll";

const BTC = "KRW-BTC";
const SPANS = [
  [60, "60분"],
  [120, "120분"],
  [240, "240분"],
] as const;
const MIN_VALUE = 1e8; // 움직임 큰 마켓은 거래대금 1억원 이상만
const LIVE = { ok: "실시간", late: "늦음", stale: "멈춤" } as const;
const SHARE_COLORS = ["var(--c1)", "var(--c2)", "var(--c3)", "var(--c4)", "#a48bff"];
const DAY = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul",
  month: "long",
  day: "numeric",
  weekday: "long",
});

function summary(up: number, down: number, warn: number): string {
  const lead =
    up > down
      ? `상승 마켓이 ${up}개로 하락 ${down}개보다 많고`
      : up < down
        ? `하락 마켓이 ${down}개로 상승 ${up}개보다 많고`
        : `상승과 하락이 ${up}개로 같고`;
  return `${lead}, 유의 종목은 ${warn}개예요.`;
}

function Donut({ up, flat, down }: { up: number; flat: number; down: number }) {
  const total = Math.max(1, up + flat + down);
  const C = 2 * Math.PI * 30;
  const parts: [number, string][] = [
    [up, "var(--up)"],
    [flat, "var(--muted)"],
    [down, "var(--dn)"],
  ];
  const lens = parts.map(([n]) => (n / total) * C);
  const starts = lens.map((_, i) => lens.slice(0, i).reduce((a, x) => a + x, 0));
  return (
    <svg width="80" height="80" viewBox="0 0 80 80" aria-hidden="true">
      {parts.map(([, color], i) => (
        <circle
          key={color}
          className="sweep"
          cx="40"
          cy="40"
          r="30"
          fill="none"
          stroke={color}
          strokeWidth="8"
          strokeDasharray={`${Math.max(0, lens[i] - 3)} ${C}`}
          strokeDashoffset={-starts[i]}
          transform="rotate(-90 40 40)"
          strokeLinecap="round"
        />
      ))}
      <text x="40" y="45" textAnchor="middle" fill="var(--ink)" fontSize="15" fontWeight="700">
        {Math.round((up / total) * 100)}%
      </text>
    </svg>
  );
}

export function Overview(s: Shared) {
  const [span, setSpan] = useState<(typeof SPANS)[number][0]>(120);
  const [by, setBy] = useState<"move" | "value">("move");
  const every = s.settings.refreshSec * 1000;
  const rows = useMemo(() => withChange(s.markets.filter((m) => m.close != null)), [s.markets]);
  const btcCandles = usePoll(() => api.candles(BTC, span), `${BTC}/${span}`, every);
  const btcBook = usePoll(() => api.orderbook(BTC, 60), BTC, every);
  const btc = rows.find((r) => r.market === BTC);
  const b = breadth(rows);
  const buckets = moveBuckets(rows);
  const warn = rows.filter((r) => r.is_warning).length;
  const upSeries = useMemo(() => upCountSeries(rows), [rows]);
  const movers = useMemo(() => {
    const key = (r: Row) => (by === "move" ? Math.abs(r.pct ?? 0) : (r.notional_60m ?? 0));
    return rows
      .filter((r) => (r.notional_60m ?? 0) >= MIN_VALUE)
      .sort((a, c) => key(c) - key(a))
      .slice(0, 8);
  }, [rows, by]);
  const maxMover = Math.max(1, ...movers.map((r) => r.notional_60m ?? 0));
  const share = topShare(rows, 5);
  const shareSum = share.reduce((a, x) => a + (x.row.notional_60m ?? 0), 0);
  const spreads = lowSpread(rows, 10, 5);
  const maxSpread = Math.max(
    1e-9,
    ...spreads.map((r) => Math.max(r.spread_bps ?? 0, r.spread_bps_60m_ago ?? 0)),
  );
  const favs = s.settings.favorites
    .map((f) => rows.find((r) => r.market === f))
    .filter((r): r is Row => !!r);
  const book = btcBook.data ?? [];
  const spreadNow = book.at(-1)?.spread_bps_avg ?? null;
  const spreadThen = book.find((o) => o.spread_bps_avg != null)?.spread_bps_avg ?? null;
  const spreadDelta = spreadNow != null && spreadThen != null ? spreadNow - spreadThen : null;
  const fr = freshness(btc?.price_at, s.now);

  if (s.loading && !s.markets.length) return <p className="empty">마켓을 불러오는 중…</p>;

  return (
    <>
      <div className="head rise">
        <div>
          <h1>시장 개요</h1>
          <p className="sub meta">
            <span>{DAY.format(new Date(s.now))}</span>
            <span>{summary(b.up, b.down, warn)}</span>
          </p>
        </div>
        <div className="head-actions">
          <a className="btn" href={href({ page: "settings" })}>
            <Icon name="refresh" size={16} />
            {s.settings.refreshSec}초마다 갱신
          </a>
          <a className="btn pri" href={href({ page: "markets" })}>
            마켓 전체 보기
            <Icon name="arrow" size={16} />
          </a>
        </div>
      </div>

      <div className="grid2 g-hero">
        <Card delay={0.05}>
          <div className="ch">
            <div>
              <div className="lbl">
                {btc?.korean_name ?? "비트코인"} <span className="mut">{BTC}</span>{" "}
                <span
                  className={`live${fr.level === "ok" ? " ok" : ""}`}
                  style={{ height: 24, fontSize: 11 }}
                >
                  <span className="dot" />
                  {LIVE[fr.level]}
                </span>
              </div>
              <div className="hero-price">
                <span className="big">
                  <Flash value={btc?.close ?? null}>{formatPrice(btc?.close)}</Flash>
                  <small>원</small>
                </span>
                <Change pct={btc?.pct ?? null} style={{ height: 26, fontSize: 12.5 }} />
              </div>
              <div className="mut hero-sub">
                최근 60분 거래대금 {formatKrwShort(btc?.notional_60m)}원, 확정 캔들{" "}
                {kst(btc?.last_minute).slice(-5)}
              </div>
            </div>
            <Seg label="차트 구간" value={span} options={SPANS} onChange={setSpan} />
          </div>
          {btcCandles.loading ? (
            <p className="empty">캔들을 불러오는 중…</p>
          ) : (
            <CandleChart key={span} candles={btcCandles.data ?? []} />
          )}
          {btcCandles.error && <p className="error">캔들 갱신 실패: {btcCandles.error}</p>}
        </Card>

        <div className="col stats">
          <article className="glass stat rise lift" style={{ "--d": ".15s" } as CSSProperties}>
            <div className="lbl">
              <Icon name="up" size={16} />
              상승 마켓
            </div>
            <div className="stat-row">
              <span className="v">{b.up}</span>
              <span className="chip up">
                ▲ {Math.round((b.up / Math.max(1, rows.length)) * 100)}%
              </span>
              <span className="mut stat-note">{rows.length}개 중</span>
            </div>
            <MiniArea values={upSeries} color="var(--up)" />
          </article>
          <article
            className="glass stat rise lift stat-donut"
            style={{ "--d": ".22s" } as CSSProperties}
          >
            <div>
              <div className="lbl">
                <Icon name="layers" size={16} />
                시장 폭
              </div>
              <div className="donut-legend">
                <span className="up">상승 {b.up}</span>
                <span className="mut">보합 {b.flat}</span>
                <span className="dn">하락 {b.down}</span>
              </div>
            </div>
            <Donut {...b} />
          </article>
          <article className="glass stat rise lift" style={{ "--d": ".29s" } as CSSProperties}>
            <div className="lbl">
              <Icon name="pulse" size={16} />
              BTC 평균 스프레드
            </div>
            <div className="stat-row">
              <span className="v">
                {spreadNow != null ? spreadNow.toFixed(2) : "-"}
                <small className="unit">bps</small>
              </span>
              {spreadDelta != null && (
                <span className={`chip ${spreadDelta <= 0 ? "gd" : "wn"}`}>
                  {spreadDelta <= 0 ? "▼" : "▲"} {Math.abs(spreadDelta).toFixed(2)}
                </span>
              )}
            </div>
            <MiniArea values={book.map((o) => o.spread_bps_avg)} color="var(--dn)" />
          </article>
        </div>
      </div>

      <div className="grid2 g-movers">
        <Card delay={0.2}>
          <CardHead
            title="움직임이 큰 마켓"
            sub="최근 60분 첫 종가 대비, 거래대금 1억원 이상인 마켓"
          >
            <Seg
              label="정렬"
              value={by}
              options={[
                ["move", "변동순"],
                ["value", "거래대금순"],
              ]}
              onChange={setBy}
            />
          </CardHead>
          <div className="table-scroll">
            <table>
              <thead>
                <tr>
                  <th>마켓</th>
                  <th className="r">현재가 (원)</th>
                  <th className="r">60분 변동</th>
                  <th>60분 거래대금</th>
                  <th>추세</th>
                </tr>
              </thead>
              <tbody>
                {movers.map((r, i) => (
                  <tr
                    key={r.market}
                    className="rw rise"
                    style={{ "--d": `${0.35 + i * 0.04}s` } as CSSProperties}
                    onClick={() =>
                      (window.location.hash = href({ page: "market", market: r.market }))
                    }
                  >
                    <td>
                      <a href={href({ page: "market", market: r.market })} className="row-link">
                        <MarketName market={r.market} name={r.korean_name} warning={r.is_warning} />
                      </a>
                    </td>
                    <td className="r">
                      <Flash value={r.close}>{formatPrice(r.close)}</Flash>
                    </td>
                    <td className="r">
                      <Change pct={r.pct} />
                    </td>
                    <td>
                      <div className="bar-cell">
                        <div className="bar">
                          <i
                            className="growX"
                            style={
                              {
                                "--d": `${0.4 + i * 0.04}s`,
                                width: `${((r.notional_60m ?? 0) / maxMover) * 100}%`,
                                background: "linear-gradient(90deg,var(--c1),var(--c2))",
                              } as CSSProperties
                            }
                          />
                        </div>
                        <span className="bar-val">{formatKrwShort(r.notional_60m)}</span>
                      </div>
                    </td>
                    <td>
                      <Spark values={r.closes_60m} pct={r.pct} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            {movers.length === 0 && (
              <p className="empty">최근 60분 거래대금 1억원 이상인 마켓이 없습니다.</p>
            )}
          </div>
        </Card>

        <Card delay={0.26} className="share-card">
          <CardHead
            title="60분 거래대금 비중"
            sub={`상위 ${share.length}개 마켓 합계 ${formatKrwShort(shareSum)}원`}
          />
          <div className="share-bar" aria-hidden="true">
            {share.map((x, i) => (
              <i
                key={x.row.market}
                className="growX"
                style={
                  {
                    "--d": `${0.3 + i * 0.06}s`,
                    width: `${x.share * 100}%`,
                    background: SHARE_COLORS[i],
                  } as CSSProperties
                }
              />
            ))}
          </div>
          <ul className="share-list">
            {share.map((x, i) => (
              <li key={x.row.market}>
                <a href={href({ page: "market", market: x.row.market })}>
                  <i style={{ background: SHARE_COLORS[i] }} />
                  <b>{x.row.korean_name}</b>
                  <span className="mut">{formatKrwShort(x.row.notional_60m)}</span>
                  <span className="pct">{(x.share * 100).toFixed(1)}%</span>
                  <Change pct={x.row.pct} />
                </a>
              </li>
            ))}
          </ul>
          <div className="dist">
            <div className="mut dist-title">60분 변동 분포</div>
            <dl>
              <div>
                <dt>급등 ≥5%</dt>
                <dd className="up">{buckets.surge}</dd>
              </div>
              <div>
                <dt>상승</dt>
                <dd className="up">{buckets.up}</dd>
              </div>
              <div>
                <dt>하락</dt>
                <dd className="dn">{buckets.down}</dd>
              </div>
              <div>
                <dt>급락 ≤−5%</dt>
                <dd className="dn">{buckets.plunge}</dd>
              </div>
            </dl>
          </div>
        </Card>
      </div>

      <div className="grid2 g-bottom">
        <Card delay={0.3}>
          <CardHead
            title="호가 스프레드가 낮은 마켓"
            sub="거래대금 상위 10개의 1분 평균(bps). 회색 막대는 한 시간 전 값이에요."
          >
            <a className="btn sm" href={href({ page: "markets" })}>
              마켓 보기 <Icon name="arrow" size={14} />
            </a>
          </CardHead>
          <ul className="spread-list">
            {spreads.map((r, i) => (
              <li key={r.market}>
                <a href={href({ page: "market", market: r.market })}>{r.korean_name}</a>
                <div className="bar spread-bar">
                  {r.spread_bps_60m_ago != null && (
                    <i
                      className="ago"
                      style={{ width: `${(r.spread_bps_60m_ago / maxSpread) * 100}%` }}
                    />
                  )}
                  <i
                    className="growX now"
                    style={
                      {
                        "--d": `${0.35 + i * 0.05}s`,
                        width: `${((r.spread_bps ?? 0) / maxSpread) * 100}%`,
                      } as CSSProperties
                    }
                  />
                </div>
                <span className="spread-val">{r.spread_bps?.toFixed(2)} bps</span>
              </li>
            ))}
            {spreads.length === 0 && <p className="empty">호가 요약이 아직 없습니다.</p>}
          </ul>
        </Card>

        <Card delay={0.36}>
          <CardHead title="관심 마켓" sub="개요 화면 위쪽에 먼저 보여 줍니다">
            <a className="btn sm" href={href({ page: "settings" })}>
              설정
            </a>
          </CardHead>
          {favs.length === 0 ? (
            <div className="empty-box">
              <div className="mark soft">
                <Icon name="star" size={20} />
              </div>
              <b>아직 없습니다</b>
              <p className="mut">마켓 목록에서 별을 누르면 여기에 모여요.</p>
              <a className="btn pri" href={href({ page: "markets" })}>
                마켓 목록 열기
              </a>
            </div>
          ) : (
            <ul className="fav-list">
              {favs.map((r) => (
                <li key={r.market}>
                  <a href={href({ page: "market", market: r.market })}>
                    <MarketName market={r.market} name={r.korean_name} warning={r.is_warning} />
                    <span className="fav-right">
                      <Flash value={r.close}>{formatPrice(r.close)}</Flash>
                      <Change pct={r.pct} />
                    </span>
                  </a>
                </li>
              ))}
            </ul>
          )}
        </Card>
      </div>
    </>
  );
}
