import { useMemo, useState } from "react";
import type { Shared } from "./App";
import { formatPrice } from "./chart";
import { direction, formatKrwShort, type Row, withChange } from "./market";
import { href } from "./route";
import { Card, Change, Spark, Star } from "./ui";

type Filter = "all" | "up" | "down" | "warn" | "fav";
type Sort = "value" | "move" | "name";
const PAGE = 20;

export function Markets(s: Shared) {
  const [q, setQ] = useState("");
  const [filter, setFilter] = useState<Filter>("all");
  const [sort, setSort] = useState<Sort>("value");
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
  const chips: [Filter, string][] = [
    ["all", "전체"],
    ["up", "상승"],
    ["down", "하락"],
    ["warn", "유의"],
    ["fav", "관심"],
  ];
  const k = q.trim();
  const shown = rows
    .filter(test[filter])
    .filter(
      (r) =>
        !k ||
        r.market.includes(k.toUpperCase()) ||
        r.korean_name.includes(k) ||
        r.english_name.toLowerCase().includes(k.toLowerCase()),
    )
    .sort((a, b) =>
      sort === "name"
        ? a.korean_name.localeCompare(b.korean_name, "ko")
        : sort === "move"
          ? Math.abs(b.pct ?? 0) - Math.abs(a.pct ?? 0)
          : (b.notional_60m ?? 0) - (a.notional_60m ?? 0),
    );
  const pages = Math.max(1, Math.ceil(shown.length / PAGE));
  const p = Math.min(page, pages - 1);
  const slice = shown.slice(p * PAGE, p * PAGE + PAGE);
  const maxValue = Math.max(1, ...shown.map((r) => r.notional_60m ?? 0));
  const reset = () => setPage(0);

  return (
    <>
      <header className="page-head rise">
        <div>
          <p className="sub">KRW 전체 마켓</p>
          <h1>마켓 목록</h1>
        </div>
        <label className="search">
          <input
            type="search"
            aria-label="마켓 검색"
            placeholder="마켓·이름 검색 (예: KRW-BTC, 비트)"
            value={q}
            onChange={(e) => {
              setQ(e.target.value);
              reset();
            }}
          />
          <svg
            width="20"
            height="20"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            strokeWidth="2"
            strokeLinecap="round"
            aria-hidden="true"
          >
            <circle cx="11" cy="11" r="7" />
            <path d="M20 20l-4-4" />
          </svg>
        </label>
      </header>

      <div className="toolbar rise" style={{ animationDelay: "0.08s" }}>
        <div className="chips" role="group" aria-label="마켓 거르기">
          {chips.map(([f, label]) => (
            <button
              type="button"
              key={f}
              aria-pressed={filter === f}
              onClick={() => {
                setFilter(f);
                reset();
              }}
            >
              {label}
              <span className="num n">{rows.filter(test[f]).length}</span>
            </button>
          ))}
        </div>
        <div className="seg" role="group" aria-label="정렬">
          {(
            [
              ["value", "거래대금순"],
              ["move", "변동순"],
              ["name", "이름순"],
            ] as [Sort, string][]
          ).map(([v, label]) => (
            <button type="button" key={v} aria-pressed={sort === v} onClick={() => setSort(v)}>
              {label}
            </button>
          ))}
        </div>
      </div>

      <Card delay={0.16}>
        <div className="table-scroll">
          <div className="table all">
            <div className="thead">
              <span />
              <span>마켓</span>
              <span className="r">현재가 (원)</span>
              <span className="r">60분 변동</span>
              <span>60분 거래대금</span>
              <span>추세</span>
            </div>
            {slice.map((r, i) => (
              <a
                key={r.market}
                className="trow rowh rise"
                style={{ animationDelay: `${0.2 + i * 0.03}s` }}
                href={href({ page: "market", market: r.market })}
              >
                <Star
                  on={favs.includes(r.market)}
                  market={r.market}
                  onToggle={() => s.toggleFav(r.market)}
                />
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
                      style={{ width: `${((r.notional_60m ?? 0) / maxValue) * 100}%` }}
                    />
                  </span>
                  <span className="num val">{formatKrwShort(r.notional_60m)}</span>
                </span>
                <Spark values={r.closes_60m} pct={r.pct} />
              </a>
            ))}
            {slice.length === 0 && <p className="empty">맞는 마켓이 없습니다.</p>}
          </div>
        </div>
        <div className="pager">
          <span className="sub num">
            {shown.length ? `${p * PAGE + 1}–${Math.min(shown.length, (p + 1) * PAGE)}` : 0} /{" "}
            {shown.length}개
          </span>
          <div className="seg">
            <button type="button" disabled={p === 0} onClick={() => setPage(p - 1)}>
              이전
            </button>
            <button type="button" disabled={p >= pages - 1} onClick={() => setPage(p + 1)}>
              다음
            </button>
          </div>
        </div>
      </Card>
    </>
  );
}
