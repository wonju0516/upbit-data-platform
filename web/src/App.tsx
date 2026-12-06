import { useMemo, useState } from "react";
import { api, type Market } from "./api";
import { CandleChart } from "./CandleChart";
import { formatPrice, freshness, kst } from "./chart";
import { useNow, usePoll } from "./usePoll";

function Fresh({ iso, now }: { iso: string | null | undefined; now: number }) {
  const f = freshness(iso, now);
  const label = { ok: "정상", late: "늦음", stale: "멈춤" }[f.level];
  return (
    <span className={`fresh ${f.level}`}>
      {label} · 마지막 분 {kst(iso)}
      {f.seconds != null && ` (${Math.round(f.seconds / 60)}분 전)`}
    </span>
  );
}

function MarketList(props: { markets: Market[]; selected: string; onSelect: (m: string) => void }) {
  const [q, setQ] = useState("");
  const shown = useMemo(() => {
    const k = q.trim().toUpperCase();
    return props.markets.filter(
      (m) => !k || m.market.includes(k) || m.korean_name.includes(q.trim()),
    );
  }, [props.markets, q]);
  return (
    <nav className="markets" aria-label="마켓 목록">
      <input
        type="search"
        placeholder="마켓·이름 검색"
        value={q}
        onChange={(e) => setQ(e.target.value)}
        aria-label="마켓 검색"
      />
      <ul>
        {shown.map((m) => (
          <li key={m.market}>
            <button
              type="button"
              aria-current={m.market === props.selected}
              onClick={() => props.onSelect(m.market)}
            >
              <span className="name">
                {m.korean_name}
                {m.is_warning && <em className="warn">유의</em>}
              </span>
              <span className="code">{m.market}</span>
              <span className="price">{formatPrice(m.close)}</span>
            </button>
          </li>
        ))}
        {shown.length === 0 && <li className="empty">맞는 마켓이 없습니다.</li>}
      </ul>
    </nav>
  );
}

function Orderbook({ market }: { market: string }) {
  const ob = usePoll(() => api.orderbook(market, 30), market, 15000);
  const last = ob.data?.[ob.data.length - 1];
  if (ob.loading) return <p className="empty">호가 요약을 불러오는 중…</p>;
  if (!last) return <p className="empty">{ob.error ?? "최근 호가 요약이 없습니다."}</p>;
  const rows: [string, string][] = [
    ["스프레드(1분 평균)", `${last.spread_bps_avg?.toFixed(2) ?? "-"} bps`],
    ["매수·매도 잔량 불균형(분 끝)", last.imbalance_close?.toFixed(3) ?? "-"],
    ["매수 잔량 1~5호가", formatPrice(last.bid_size_l1_5_close)],
    ["매도 잔량 1~5호가", formatPrice(last.ask_size_l1_5_close)],
    ["그 분 스냅샷 수", String(last.snapshot_count)],
    ["마지막 호가 수신", kst(last.last_event_at)],
  ];
  return (
    <dl className="kv">
      {rows.map(([k, v]) => (
        <div key={k}>
          <dt>{k}</dt>
          <dd>{v}</dd>
        </div>
      ))}
    </dl>
  );
}

function Recon() {
  const r = usePoll(() => api.recon(14), "recon", 300000);
  if (r.loading) return <p className="empty">대사 결과를 불러오는 중…</p>;
  if (!r.data?.length) return <p className="empty">{r.error ?? "대사 결과가 아직 없습니다."}</p>;
  return (
    <table className="recon">
      <thead>
        <tr>
          <th>날짜(UTC)</th>
          <th>공식 분</th>
          <th>일치</th>
          <th>반올림 차이</th>
          <th>값 차이</th>
          <th>빠짐</th>
          <th>공백으로 빠짐</th>
        </tr>
      </thead>
      <tbody>
        {r.data.map((d) => (
          <tr key={d.recon_date}>
            <td>{d.recon_date}</td>
            <td>{d.official_minutes.toLocaleString("ko-KR")}</td>
            <td>{((d.match_minutes / Math.max(1, d.official_minutes)) * 100).toFixed(2)}%</td>
            <td>{d.rounded_minutes.toLocaleString("ko-KR")}</td>
            <td className={d.diff_minutes ? "bad" : ""}>{d.diff_minutes}</td>
            <td className={d.missing_minutes ? "bad" : ""}>{d.missing_minutes}</td>
            <td>{d.gap_missing_minutes}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export default function App() {
  const markets = usePoll(api.markets, "markets", 30000);
  const [selected, setSelected] = useState("KRW-BTC");
  const candles = usePoll(() => api.candles(selected, 120), selected, 15000);
  const cur = markets.data?.find((m) => m.market === selected);
  const now = useNow(10000);

  return (
    <div className="app">
      <header>
        <h1>업비트 KRW 파이프라인</h1>
        <p>Gold 1분 캔들을 PostgreSQL로 복사한 값입니다. 체결 시각 기준 UTC 저장, 화면은 KST.</p>
      </header>
      {markets.error && !markets.data && <p className="error">API 연결 실패: {markets.error}</p>}
      <main>
        <MarketList markets={markets.data ?? []} selected={selected} onSelect={setSelected} />
        <section className="detail">
          <div className="title">
            <h2>
              {cur?.korean_name ?? selected} <small>{selected}</small>
            </h2>
            <strong className="now">{formatPrice(cur?.close)}</strong>
            <Fresh iso={cur?.last_minute} now={now} />
          </div>
          {candles.loading ? (
            <p className="empty">캔들을 불러오는 중…</p>
          ) : (
            <CandleChart candles={candles.data ?? []} />
          )}
          {candles.error && <p className="error">캔들 갱신 실패: {candles.error}</p>}
          <h3>호가 요약 (최근 분)</h3>
          <Orderbook market={selected} />
        </section>
      </main>
      <section className="recon-wrap">
        <h3>공식 1분 캔들 대사 (최근 14일)</h3>
        <Recon />
      </section>
    </div>
  );
}
