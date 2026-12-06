import { type ReactNode, useMemo, useState } from "react";
import { api } from "./api";
import type { Shared } from "./App";
import { formatPrice, freshness, kst } from "./chart";
import { direction, formatKrwShort, type Row, withChange } from "./market";
import { href } from "./route";
import { AreaLine, Card, CardHead, Change, Spark, Star } from "./ui";
import { usePoll } from "./usePoll";

function Stat(props: {
  label: string;
  value: string;
  unit?: string;
  note: string;
  delay: number;
  children?: ReactNode;
}) {
  return (
    <div className="glass rise lift stat" style={{ animationDelay: `${props.delay}s` }}>
      <div className="stat-label">{props.label}</div>
      <div className="stat-row">
        <div className="num stat-value">
          {props.value}
          {props.unit && <span className="unit">{props.unit}</span>}
        </div>
        {props.children}
      </div>
      <div className="sub">{props.note}</div>
    </div>
  );
}

function Detail({
  row,
  refreshSec,
  fav,
  onFav,
}: {
  row: Row;
  refreshSec: number;
  fav: boolean;
  onFav: () => void;
}) {
  const ob = usePoll(() => api.orderbook(row.market, 10), row.market, refreshSec * 1000);
  const last = ob.data?.[ob.data.length - 1];
  const facts: [string, string][] = [
    [
      "호가 스프레드 (1분 평균)",
      last?.spread_bps_avg != null ? `${last.spread_bps_avg.toFixed(2)} bps` : "-",
    ],
    [
      "호가 불균형 (분 끝)",
      last?.imbalance_close != null
        ? `${last.imbalance_close >= 0 ? "+" : ""}${last.imbalance_close.toFixed(3)}`
        : "-",
    ],
    ["최근 60분 거래대금", `${formatKrwShort(row.notional_60m)}원`],
  ];
  return (
    <Card className="detail" delay={0.32}>
      <div className="detail-head">
        <div>
          <p className="sub">
            선택한 마켓 · {row.market} <Star on={fav} market={row.market} onToggle={onFav} />
          </p>
          <h2 className="big">
            {row.korean_name}
            {row.is_warning && <em className="warn">유의</em>}
          </h2>
        </div>
        <div className="right">
          <div className="num price">{formatPrice(row.close)}원</div>
          <Change pct={row.pct} />
        </div>
      </div>
      <AreaLine
        key={row.market}
        values={row.closes_60m ?? []}
        label={`${row.korean_name} 최근 60분 종가`}
      />
      <div className="axis-x">
        <span>-60분</span>
        <span>-45</span>
        <span>-30</span>
        <span>-15</span>
        <span>{kst(row.last_minute).slice(-5)}</span>
      </div>
      <dl className="facts">
        {facts.map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd className="num">{v}</dd>
          </div>
        ))}
      </dl>
      <a className="btn ghost" href={href({ page: "market", market: row.market })}>
        1분 캔들 차트와 호가 추이 보기
      </a>
    </Card>
  );
}

export function Overview(s: Shared) {
  const [by, setBy] = useState<"move" | "value">("move");
  const rows = useMemo(() => withChange(s.markets.filter((m) => m.close != null)), [s.markets]);
  const top = useMemo(() => {
    const key = (r: Row) => (by === "move" ? Math.abs(r.pct ?? 0) : (r.notional_60m ?? 0));
    return [...rows].sort((a, b) => key(b) - key(a)).slice(0, 10);
  }, [rows, by]);
  const [picked, setPicked] = useState<string | null>(null);
  const sel = rows.find((r) => r.market === picked) ?? top[0];
  const maxValue = Math.max(1, ...top.map((r) => r.notional_60m ?? 0));
  const ups = rows.filter((r) => direction(r.pct) === "up").length;
  const downs = rows.filter((r) => direction(r.pct) === "down").length;
  const best = [...rows].sort((a, b) => (b.pct ?? -Infinity) - (a.pct ?? -Infinity))[0];
  const favs = s.settings.favorites
    .map((f) => rows.find((r) => r.market === f))
    .filter((r): r is Row => !!r);
  const lastMin = rows.reduce<string | null>(
    (a, r) => (r.last_minute && (!a || r.last_minute > a) ? r.last_minute : a),
    null,
  );
  const fr = freshness(lastMin, s.now);

  if (s.loading && !s.markets.length) return <p className="empty">마켓을 불러오는 중…</p>;

  return (
    <>
      <header className="page-head rise">
        <div>
          <p className="sub">KRW 전체 마켓 · 최근 60분</p>
          <h1>지금 어느 코인이 움직이고 있나</h1>
        </div>
      </header>

      <div className="grid-stats">
        <Stat
          label="데이터가 있는 마켓"
          value={String(rows.length)}
          unit="개"
          note={`전체 ${s.markets.length}개 중 1분 캔들이 있는 마켓`}
          delay={0.1}
        />
        <Stat
          label="60분 상승 · 하락"
          value={`${ups} · ${downs}`}
          unit="개"
          note={`보합 ${rows.length - ups - downs}개 · 첫 종가 대비`}
          delay={0.17}
        />
        <Stat
          label="가장 많이 오른 마켓"
          value={best ? best.korean_name : "-"}
          note={best ? `${best.market} · ${best.pct?.toFixed(2) ?? "-"}%` : "-"}
          delay={0.24}
        >
          {best && <Spark values={best.closes_60m} pct={best.pct} w={84} h={36} />}
        </Stat>
        <Stat
          label="마지막 1분"
          value={fr.seconds == null ? "-" : String(Math.max(0, Math.round(fr.seconds / 60)))}
          unit="분 전"
          note={`${kst(lastMin)} KST · ${{ ok: "정상", late: "늦음(4분 넘음)", stale: "멈춤(15분 넘음)" }[fr.level]}`}
          delay={0.31}
        />
      </div>

      {favs.length > 0 && (
        <Card delay={0.2}>
          <CardHead title="관심 마켓" sub="설정이나 마켓 목록의 ☆로 넣고 뺍니다" />
          <div className="fav-grid">
            {favs.map((r) => (
              <a
                key={r.market}
                className="fav lift"
                href={href({ page: "market", market: r.market })}
              >
                <div>
                  <div className="name">{r.korean_name}</div>
                  <div className="sub">{r.market}</div>
                </div>
                <div className="right">
                  <div className="num">{formatPrice(r.close)}</div>
                  <Change pct={r.pct} />
                </div>
              </a>
            ))}
          </div>
        </Card>
      )}

      <div className="split">
        <Card className="wide" delay={0.25}>
          <CardHead
            title={by === "move" ? "60분 변동 큰 마켓" : "60분 거래대금 큰 마켓"}
            sub="행을 고르면 오른쪽에 자세히 보입니다"
          >
            <div className="seg" role="group" aria-label="정렬 기준">
              <button type="button" aria-pressed={by === "move"} onClick={() => setBy("move")}>
                변동순
              </button>
              <button type="button" aria-pressed={by === "value"} onClick={() => setBy("value")}>
                거래대금순
              </button>
            </div>
          </CardHead>
          <div className="table-scroll">
            <div className="table top">
              <div className="thead">
                <span>#</span>
                <span>마켓</span>
                <span className="r">현재가 (원)</span>
                <span className="r">60분 변동</span>
                <span>60분 거래대금</span>
                <span>추세</span>
              </div>
              {top.map((r, i) => (
                <button
                  type="button"
                  key={r.market}
                  className="trow rowh rise"
                  aria-pressed={sel?.market === r.market}
                  style={{ animationDelay: `${0.3 + i * 0.06}s` }}
                  onClick={() => setPicked(r.market)}
                >
                  <span className="num muted">{i + 1}</span>
                  <span className="mk">
                    <span className="name">
                      {r.korean_name}
                      {r.is_warning && <em className="warn">유의</em>}
                    </span>
                    <span className="sub">{r.market}</span>
                  </span>
                  <span className="num r">{formatPrice(r.close)}</span>
                  <span className="r strong">
                    <Change pct={r.pct} />
                  </span>
                  <span className="bar-cell">
                    <span className="bar">
                      <span
                        className="growX"
                        style={{
                          width: `${((r.notional_60m ?? 0) / maxValue) * 100}%`,
                          animationDelay: `${0.3 + i * 0.06}s`,
                        }}
                      />
                    </span>
                    <span className="num val">{formatKrwShort(r.notional_60m)}</span>
                  </span>
                  <Spark values={r.closes_60m} pct={r.pct} />
                </button>
              ))}
              {top.length === 0 && <p className="empty">최근 60분 캔들이 있는 마켓이 없습니다.</p>}
            </div>
          </div>
        </Card>
        {sel && (
          <Detail
            row={sel}
            refreshSec={s.settings.refreshSec}
            fav={s.settings.favorites.includes(sel.market)}
            onFav={() => s.toggleFav(sel.market)}
          />
        )}
      </div>
    </>
  );
}
