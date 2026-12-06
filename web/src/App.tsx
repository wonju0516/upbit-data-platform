import { useEffect, useMemo, useState, useSyncExternalStore } from "react";
import { api, type Market } from "./api";
import { freshness } from "./chart";
import { MarketDetail } from "./MarketDetail";
import { Markets } from "./Markets";
import { Overview } from "./Overview";
import { href, parseHash, type Route } from "./route";
import { KEY, parseSettings, type Settings, toggleFavorite, toneColors } from "./settings";
import { SettingsPage } from "./SettingsPage";
import { useNow, usePoll } from "./usePoll";

const NAV: { page: Route["page"]; label: string; icon: string }[] = [
  { page: "overview", label: "개요", icon: "M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z" },
  { page: "markets", label: "마켓", icon: "M5 20V11M12 20V4M19 20v-6" },
  { page: "settings", label: "설정", icon: "M4 7h10M18 7h2M4 17h2M10 17h10M14 4v6M6 14v6" },
];

function subscribe(cb: () => void) {
  window.addEventListener("hashchange", cb);
  return () => window.removeEventListener("hashchange", cb);
}

/** 화면이 같이 쓰는 값 */
export type Shared = {
  markets: Market[];
  error: string | null;
  loading: boolean;
  now: number;
  settings: Settings;
  setSettings: (s: Settings) => void;
  toggleFav: (m: string) => void;
};

export default function App() {
  const hash = useSyncExternalStore(subscribe, () => window.location.hash);
  const route = parseHash(hash);
  const [settings, setSettings] = useState(() => parseSettings(localStorage.getItem(KEY)));
  const markets = usePoll(api.markets, "markets", settings.refreshSec * 1000);
  const now = useNow(10000);

  useEffect(() => {
    localStorage.setItem(KEY, JSON.stringify(settings));
    const root = document.documentElement.style;
    const t = toneColors(settings.colors);
    root.setProperty("--accent", settings.accent);
    root.setProperty("--up", t.up);
    root.setProperty("--down", t.down);
  }, [settings]);

  const latest = useMemo(
    () =>
      (markets.data ?? []).reduce<string | null>(
        (a, m) => (m.last_minute && (!a || m.last_minute > a) ? m.last_minute : a),
        null,
      ),
    [markets.data],
  );
  const f = freshness(latest, now);
  const shared: Shared = {
    markets: markets.data ?? [],
    error: markets.error,
    loading: markets.loading,
    now,
    settings,
    setSettings,
    toggleFav: (m) =>
      setSettings({ ...settings, favorites: toggleFavorite(settings.favorites, m) }),
  };
  const active = route.page === "market" ? "markets" : route.page;

  return (
    <div className="shell">
      <aside className="side">
        <div className="brand">
          <div className="logo" aria-hidden="true">
            <svg
              width="22"
              height="22"
              viewBox="0 0 24 24"
              fill="none"
              strokeWidth="2"
              strokeLinecap="round"
              strokeLinejoin="round"
            >
              <path d="M3 12h4l3-8 4 16 3-8h4" />
            </svg>
          </div>
          <div>
            <div className="brand-name">업비트 KRW 시세</div>
            <div className="brand-sub">Gold 1분 캔들 · 개인 화면</div>
          </div>
        </div>
        <nav aria-label="주 메뉴" className="nav">
          {NAV.map((n) => (
            <a
              key={n.page}
              href={href({ page: n.page } as Route)}
              className="rowh"
              aria-current={active === n.page ? "page" : undefined}
            >
              <svg
                width="20"
                height="20"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2"
                strokeLinecap="round"
                strokeLinejoin="round"
                aria-hidden="true"
              >
                <path d={n.icon} />
              </svg>
              {n.label}
            </a>
          ))}
        </nav>
        <div className="glass status" role="status">
          <div className="status-line">
            <span className={`dot ${f.level}${f.level === "ok" ? " live" : ""}`} />
            {{ ok: "데이터 정상", late: "데이터 늦음", stale: "데이터 멈춤" }[f.level]}
          </div>
          <div className="sub">
            {f.seconds == null
              ? "마지막 분 없음"
              : `마지막 분 ${Math.max(0, Math.round(f.seconds / 60))}분 전`}
            <br />
            수집·Kafka·대사 상태는 Grafana 보드에서
          </div>
        </div>
      </aside>
      <main className="main" key={route.page === "market" ? route.market : route.page}>
        {markets.error && !markets.data && (
          <p className="error rise">API 연결 실패: {markets.error}</p>
        )}
        {route.page === "overview" && <Overview {...shared} />}
        {route.page === "markets" && <Markets {...shared} />}
        {route.page === "market" && <MarketDetail {...shared} market={route.market} />}
        {route.page === "settings" && <SettingsPage {...shared} />}
        <footer className="foot">
          투자 권유나 자동매매 도구가 아닙니다. 시세 데이터의 저작권은 두나무에 있고, 이 화면은
          수집한 Gold 1분 캔들을 PostgreSQL로 복사한 값입니다(체결 시각 UTC 저장, 화면은 KST).
        </footer>
      </main>
    </div>
  );
}
