// 화면 설정(브라우저 localStorage). 잘못된 값은 기본값으로 바꾼다.

/** 시안의 포인트 색(파랑·보라·민트·주황). 첫 값이면 시안 토큰을 그대로 쓴다. */
export const ACCENTS = ["#5b8cff", "#8b8bff", "#3ddbb0", "#f6b84e"] as const;
export const ACCENT_NAMES = ["파랑", "보라", "민트", "주황"] as const;
export const REFRESH = [10, 30, 60] as const;
/** 마켓 목록(현재가)만 따로 자주 조회. DB에는 2초마다 들어오므로(09 M90) 같은 간격. 캔들·호가는 refreshSec */
export const LIVE_PRICE_MS = 2000;

export type Settings = {
  /** kr: 상승 붉은색·하락 푸른색(한국식), us: 반대 */
  colors: "kr" | "us";
  accent: (typeof ACCENTS)[number];
  refreshSec: (typeof REFRESH)[number];
  favorites: string[];
};

export const DEFAULTS: Settings = {
  colors: "kr",
  accent: ACCENTS[0],
  refreshSec: 30,
  favorites: [],
};
export const KEY = "upbit-web-settings";
const MARKET = /^KRW-[A-Z0-9]+$/;

export function parseSettings(raw: string | null): Settings {
  let o: Record<string, unknown> = {};
  try {
    const v: unknown = raw ? JSON.parse(raw) : {};
    if (v && typeof v === "object" && !Array.isArray(v)) o = v as Record<string, unknown>;
  } catch {
    // 깨진 값은 기본값으로
  }
  const pick = <T>(list: readonly T[], v: unknown, d: T): T =>
    list.includes(v as T) ? (v as T) : d;
  const favs = Array.isArray(o.favorites)
    ? o.favorites.filter((m): m is string => typeof m === "string" && MARKET.test(m))
    : [];
  return {
    colors: pick(["kr", "us"] as const, o.colors, DEFAULTS.colors),
    accent: pick(ACCENTS, o.accent, DEFAULTS.accent),
    refreshSec: pick(REFRESH, o.refreshSec, DEFAULTS.refreshSec),
    favorites: [...new Set(favs)].slice(0, 30),
  };
}

// 시안 토큰(--up·--upbg, --dn·--dnbg)
const RED = { fg: "#ff8d9b", bg: "rgba(255,125,141,.14)" };
const BLUE = { fg: "#7ea2ff", bg: "rgba(91,140,255,.17)" };

/** 상승·하락 색과 옅은 배경. 설정에서 반대로 바꿀 수 있다. */
export function toneColors(colors: Settings["colors"]): {
  up: string;
  upBg: string;
  down: string;
  downBg: string;
} {
  const [u, d] = colors === "kr" ? [RED, BLUE] : [BLUE, RED];
  return { up: u.fg, upBg: u.bg, down: d.fg, downBg: d.bg };
}

export function toggleFavorite(favs: string[], market: string): string[] {
  return favs.includes(market) ? favs.filter((m) => m !== market) : [...favs, market];
}
