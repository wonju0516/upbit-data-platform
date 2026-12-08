import { type CSSProperties, type ReactNode, useMemo, useState } from "react";
import type { Shared } from "./App";
import { formatPrice, kst } from "./chart";
import { breadth, direction, formatKrwShort, type Row, withChange } from "./market";
import { href } from "./route";
import { Card, Change, Flash, Icon, MarketName, RiskChip, Seg, Spark, Star } from "./ui";

type Filter = "all" | "up" | "down" | "warn" | "fav";
type Sort = "value" | "move" | "risk" | "name" | "spread";
const PAGE = 16;
const MIN_VALUE = 1e8;
const SORTS: [Sort, string][] = [
  ["value", "거래대금순"],
  ["move", "변동순"],
  ["risk", "급변동 확률순"],
  ["spread", "스프레드 낮은순"],
  ["name", "이름순"],
];

export function Markets(s: Shared & { q?: string; fav?: true }) {
  const [q, setQ] = useState(s.q ?? "");
  const [filter, setFilter] = useState<Filter>(s.fav ? "fav" : "all");
  const [sort, setSort] = useState<Sort>("value");
  const [bigOnly, setBigOnly] = useState(false);
  const [page, setPage] = useState(0);
  const rows = useMemo(() => withChange(s.markets), [s.markets]);
  const favs = s.settings.favorites;
  const test: Record<Filter, (r: Row) => boolean> = {
    all: () => true,
    up: (r) => direction(r.pct) === "up",
    down: (r) => direction(r.pct) === "down",
    warn: (r) => r.is_warning,
    fav: (r) => favs.includes(r.market),
  };
  const b = breadth(rows);
  const warn = rows.filter(test.warn).length;
  const pctOf = (n: number) => Math.round((n / Math.max(1, rows.length)) * 100);
  const k = q.trim();
  const shown = rows
    .filter(test[filter])
    .filter((r) => !bigOnly || (r.notional_60m ?? 0) >= MIN_VALUE)
    .filter(
      (r) =>
        !k ||
        r.market.includes(k.toUpperCase()) ||
        r.korean_name.includes(k) ||
        r.english_name.toLowerCase().includes(k.toLowerCase()),
    )
    .sort((a, c) =>
      sort === "name"
        ? a.korean_name.localeCompare(c.korean_name, "ko")
        : sort === "move"
          ? Math.abs(c.pct ?? 0) - Math.abs(a.pct ?? 0)
          : sort === "risk"
            ? (c.risk_prob ?? -1) - (a.risk_prob ?? -1)
            : sort === "spread"
              ? (a.spread_bps ?? Infinity) - (c.spread_bps ?? Infinity)
              : (c.notional_60m ?? 0) - (a.notional_60m ?? 0),
    );
  const pages = Math.max(1, Math.ceil(shown.length / PAGE));
  const p = Math.min(page, pages - 1);
  const slice = shown.slice(p * PAGE, p * PAGE + PAGE);
  // 막대는 전체 마켓 기준(시안 문구)
  const maxValue = Math.max(1, ...rows.map((r) => r.notional_60m ?? 0));
  const lastMin = rows.reduce<string | null>(
    (a, r) => (r.last_minute && (!a || r.last_minute > a) ? r.last_minute : a),
    null,
  );
  const pick = (f: Filter) => {
    setFilter(filter === f && f !== "all" ? "all" : f);
    setPage(0);
  };
  const kpi = (
    f: Filter,
    icon: Parameters<typeof Icon>[0]["name"],
    label: string,
    value: number,
    chip: ReactNode,
    d: number,
  ) => (
    <button
      type="button"
      className={`glass stat rise lift kpi${filter === f && f !== "all" ? " picked" : ""}`}
      style={{ "--d": `${d}s` } as CSSProperties}
      aria-pressed={filter === f}
      onClick={() => pick(f)}
    >
      <div className="lbl">
        <Icon name={icon} size={16} />
        {label}
      </div>
      <div className="stat-row">
        <span className="v">{value}</span>
        {chip}
      </div>
    </button>
  );

  return (
    <>
      <div className="head rise">
        <div>
          <h1>{filter === "fav" ? "관심 마켓" : "마켓"}</h1>
          <p className="sub">
            행을 누르면 <b>분봉과 호가</b>를 볼 수 있어요. 막대는 전체 마켓 기준이라 비트코인이 가득
            차요. 급변동 확률은 모델이 1분마다 내는 예측이고, 거래대금 상위 마켓만 있어요.
          </p>
        </div>
      </div>

      <div className="kpis">
        {kpi(
          "all",
          "chart",
          "전체 마켓",
          rows.length,
          <span className="chip fl">KRW 마켓</span>,
          0.05,
        )}
        {kpi("up", "up", "상승", b.up, <span className="chip up">▲ {pctOf(b.up)}%</span>, 0.1)}
        {kpi(
          "down",
          "down",
          "하락",
          b.down,
          <span className="chip dn">▼ {pctOf(b.down)}%</span>,
          0.15,
        )}
        {kpi(
          "warn",
          "star",
          "유의 종목",
          warn,
          <span className="chip wn">주의해서 보세요</span>,
          0.2,
        )}
      </div>

      <div className="glass toolbar rise" style={{ "--d": ".22s" } as CSSProperties}>
        <label className="pill field-search">
          <Icon name="search" size={16} />
          <input
            type="search"
            aria-label="마켓 검색"
            placeholder="이름 또는 코드로 검색"
            value={q}
            onChange={(e) => {
              setQ(e.target.value);
              setPage(0);
            }}
          />
        </label>
        <Seg
          label="마켓 거르기"
          value={filter === "up" || filter === "down" ? ("" as Filter) : filter}
          options={[
            ["all", `전체 ${rows.length}`],
            ["fav", `관심 ${rows.filter(test.fav).length}`],
            ["warn", `유의 ${warn}`],
          ]}
          onChange={pick}
        />
        <div className="sp" />
        <button
          type="button"
          className={`btn toggle${bigOnly ? " on" : ""}`}
          aria-pressed={bigOnly}
          onClick={() => {
            setBigOnly(!bigOnly);
            setPage(0);
          }}
        >
          거래대금 1억원 이상
        </button>
        <label className="btn select">
          <span className="sr-only">정렬</span>
          <select value={sort} onChange={(e) => setSort(e.target.value as Sort)} aria-label="정렬">
            {SORTS.map(([v, label]) => (
              <option key={v} value={v}>
                정렬 · {label}
              </option>
            ))}
          </select>
          <Icon name="chev" size={14} />
        </label>
      </div>

      <Card delay={0.28}>
        <div className="table-scroll">
          <table className="mk-table">
            <thead>
              <tr>
                <th aria-label="관심" />
                <th>마켓</th>
                <th className="r">현재가 (원)</th>
                <th className="r">60분 변동</th>
                <th>5분 급변동 확률</th>
                <th>60분 거래대금 (전체 마켓 기준)</th>
                <th className="r">스프레드</th>
                <th>추세</th>
              </tr>
            </thead>
            <tbody>
              {slice.map((r, i) => (
                <tr
                  key={r.market}
                  className="rw rise"
                  style={{ "--d": `${0.3 + i * 0.03}s` } as CSSProperties}
                  onClick={() =>
                    (window.location.hash = href({ page: "market", market: r.market }))
                  }
                >
                  <td className="star-cell">
                    <Star
                      on={favs.includes(r.market)}
                      market={r.market}
                      onToggle={() => s.toggleFav(r.market)}
                    />
                  </td>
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
                    <RiskChip p={r.risk_prob} />
                  </td>
                  <td>
                    <div className="bar-cell wide">
                      <div className="bar">
                        <i
                          className="growX"
                          style={
                            {
                              "--d": `${0.34 + i * 0.03}s`,
                              width: `${((r.notional_60m ?? 0) / maxValue) * 100}%`,
                              background: "linear-gradient(90deg,var(--c1),var(--c2))",
                            } as CSSProperties
                          }
                        />
                      </div>
                      <span className="bar-val">{formatKrwShort(r.notional_60m)}</span>
                    </div>
                  </td>
                  <td className="r mut">
                    {r.spread_bps != null ? `${r.spread_bps.toFixed(2)} bps` : "-"}
                  </td>
                  <td>
                    <Spark values={r.closes_60m} pct={r.pct} w={100} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {slice.length === 0 && <p className="empty">맞는 마켓이 없습니다.</p>}
        </div>
        <div className="pager">
          <span className="mut">
            {shown.length}개 중{" "}
            {shown.length ? `${p * PAGE + 1}–${Math.min(shown.length, (p + 1) * PAGE)}` : 0} ·{" "}
            {kst(lastMin)} 기준
          </span>
          <div className="pager-btns">
            <button type="button" className="btn" disabled={p === 0} onClick={() => setPage(p - 1)}>
              이전
            </button>
            <button
              type="button"
              className="btn"
              disabled={p >= pages - 1}
              onClick={() => setPage(p + 1)}
            >
              다음
            </button>
          </div>
        </div>
      </Card>
    </>
  );
}
