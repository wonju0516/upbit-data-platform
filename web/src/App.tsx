import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { api, type Market } from "./api";
import { freshness, kst } from "./chart";
import { MarketDetail } from "./MarketDetail";
import { Markets } from "./Markets";
import { Overview } from "./Overview";
import { href, parseHash, type Route } from "./route";
import { ACCENTS, KEY, parseSettings, type Settings, toggleFavorite, toneColors } from "./settings";
import { SettingsPage } from "./SettingsPage";
import { Icon } from "./ui";
import { useNow, usePoll } from "./usePoll";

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

const LEVEL = { ok: "정상", late: "늦음", stale: "멈춤" } as const;
const LEVEL_CHIP = { ok: "gd", late: "wn", stale: "dn" } as const;
const CRUMB = { overview: "개요", markets: "마켓", market: "마켓", settings: "설정" } as const;

export default function App() {
  const hash = useSyncExternalStore(subscribe, () => window.location.hash);
  const route = parseHash(hash);
  const [settings, setSettings] = useState(() => parseSettings(localStorage.getItem(KEY)));
  const [collapsed, setCollapsed] = useState(false);
  const markets = usePoll(api.markets, "markets", settings.refreshSec * 1000);
  const now = useNow(10000);
  const search = useRef<HTMLInputElement>(null);

  useEffect(() => {
    localStorage.setItem(KEY, JSON.stringify(settings));
    const root = document.documentElement.style;
    const t = toneColors(settings.colors);
    root.setProperty("--up", t.up);
    root.setProperty("--upbg", t.upBg);
    root.setProperty("--dn", t.down);
    root.setProperty("--dnbg", t.downBg);
    // 첫 포인트 색(파랑)은 시안 토큰 그대로, 나머지는 그 색에서 옅은 색·글자 색을 만든다
    for (const k of ["--accent", "--accent-soft", "--accent-text"]) root.removeProperty(k);
    if (settings.accent !== ACCENTS[0]) {
      root.setProperty("--accent", settings.accent);
      root.setProperty("--accent-soft", `color-mix(in srgb, ${settings.accent} 24%, transparent)`);
      root.setProperty("--accent-text", `color-mix(in srgb, ${settings.accent} 60%, #fff)`);
    }
  }, [settings]);

  useEffect(() => {
    // ⌘K·Ctrl+K로 검색 칸
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        search.current?.focus();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const latest = useMemo(
    () =>
      (markets.data ?? []).reduce<string | null>(
        (a, m) => (m.last_minute && (!a || m.last_minute > a) ? m.last_minute : a),
        null,
      ),
    [markets.data],
  );
  const f = freshness(latest, now);
  const ago = f.seconds == null ? null : Math.max(0, Math.round(f.seconds / 60));
  const toggleFav = (m: string) =>
    setSettings({ ...settings, favorites: toggleFavorite(settings.favorites, m) });
  const shared: Shared = {
    markets: markets.data ?? [],
    error: markets.error,
    loading: markets.loading,
    now,
    settings,
    setSettings,
    toggleFav,
  };
  const favPage = route.page === "markets" && route.fav === true;
  const active = route.page === "market" ? "markets" : favPage ? "fav" : route.page;
  const nav = (
    key: string,
    to: Route,
    icon: Parameters<typeof Icon>[0]["name"],
    label: string,
    cnt?: number,
  ) => (
    <a
      key={key}
      className={`nav${active === key ? " on" : ""}`}
      href={href(to)}
      aria-current={active === key ? "page" : undefined}
      title={collapsed ? label : undefined}
    >
      <Icon name={icon} />
      <span className="nav-label">{label}</span>
      {cnt != null && <span className="cnt">{cnt}</span>}
    </a>
  );
  const onMarket = route.page === "market" ? route.market : null;
  const isFav = onMarket != null && settings.favorites.includes(onMarket);

  return (
    <div className="app">
      <div className="bg" aria-hidden="true">
        <div className="aura a1" />
        <div className="aura a2" />
        <div className="aura a3" />
        <div className="aura a4" />
        <div className="grain" />
      </div>
      <div className={`shell${collapsed ? " collapsed" : ""}`}>
        <aside className="glass side" aria-label="사이드바">
          <div className="brand">
            <div className="mark">
              <Icon name="pulse" size={20} />
            </div>
            <div className="brand-text">
              <b>업비트 KRW 시세</b>
              <small>Gold 1분 캔들 · 개인 화면</small>
            </div>
            <button
              type="button"
              className="collapse"
              aria-label={collapsed ? "사이드바 펼치기" : "사이드바 접기"}
              aria-pressed={collapsed}
              onClick={() => setCollapsed(!collapsed)}
            >
              <Icon name="panel" size={16} />
            </button>
          </div>
          {nav("overview", { page: "overview" }, "grid", "개요")}
          <div className="grp">시세</div>
          {nav("markets", { page: "markets" }, "chart", "마켓", shared.markets.length)}
          {nav(
            "fav",
            { page: "markets", fav: true },
            "star",
            "관심 마켓",
            settings.favorites.length,
          )}
          <div className="grp">내 화면</div>
          {nav("settings", { page: "settings" }, "sliders", "설정")}
          <div className="usage" role="status">
            <div className="h">
              <span>데이터 신선도</span>
              <span className={`chip ${LEVEL_CHIP[f.level]}`}>{LEVEL[f.level]}</span>
            </div>
            <div className="bar">
              <i
                className="growX"
                style={{
                  width: `${f.seconds == null ? 0 : Math.max(4, 100 - (f.seconds / 900) * 100)}%`,
                  background: "linear-gradient(90deg,var(--c1),var(--c2))",
                }}
              />
            </div>
            <small>
              {latest ? `마지막 분 ${kst(latest).slice(-5)} · ${ago}분 전` : "마지막 분 없음"}
              <br />
              수집·Kafka·대사 상태는 Grafana 보드에서
            </small>
          </div>
        </aside>

        <div className="col">
          <header className="glass top">
            <nav className="crumbs" aria-label="현재 위치">
              <span>업비트 KRW 시세</span>
              <span style={{ opacity: 0.5 }}>›</span>
              {route.page === "market" ? (
                <>
                  <a href={href({ page: "markets" })}>마켓</a>
                  <span style={{ opacity: 0.5 }}>›</span>
                  <span className="cur">{route.market}</span>
                </>
              ) : (
                <span className="cur">{favPage ? "관심 마켓" : CRUMB[route.page]}</span>
              )}
            </nav>
            <form
              className="pill"
              role="search"
              onSubmit={(e) => {
                e.preventDefault();
                const q = search.current?.value.trim() ?? "";
                window.location.hash = href({ page: "markets", ...(q ? { q } : {}) });
              }}
            >
              <Icon name="search" size={16} />
              <input
                ref={search}
                type="search"
                aria-label="마켓 검색"
                placeholder="마켓 검색 (이름 또는 코드)"
              />
              <span className="kbd">⌘K</span>
            </form>
            <div className="sp" />
            <span className={`live${f.level === "ok" ? " ok" : ""}`} role="status">
              <span className="dot" />
              {ago == null ? "데이터 없음" : `${ago}분 전`}
            </span>
            {onMarket ? (
              <button type="button" className="btn pri" onClick={() => toggleFav(onMarket)}>
                <Icon name={isFav ? "x" : "plus"} size={16} />
                {isFav ? "관심 빼기" : "관심 추가"}
              </button>
            ) : (
              <a className="btn pri" href={href({ page: "settings" })}>
                <Icon name="plus" size={16} />
                관심 추가
              </a>
            )}
          </header>

          <main className="col main" key={route.page === "market" ? route.market : href(route)}>
            {markets.error && !markets.data && (
              <p className="error rise">API 연결 실패: {markets.error}</p>
            )}
            {route.page === "overview" && <Overview {...shared} />}
            {route.page === "markets" && <Markets {...shared} q={route.q} fav={route.fav} />}
            {route.page === "market" && <MarketDetail {...shared} market={route.market} />}
            {route.page === "settings" && <SettingsPage {...shared} />}
            <footer className="foot">
              투자 권유나 자동매매 도구가 아닙니다. 시세 데이터의 저작권은 두나무에 있고, 이 화면은
              수집한 Gold 1분 캔들을 PostgreSQL로 복사한 값입니다(체결 시각 UTC 저장, 화면은 KST).
            </footer>
          </main>
        </div>
      </div>
    </div>
  );
}
