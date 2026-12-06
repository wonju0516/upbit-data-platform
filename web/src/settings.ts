// 화면 설정(브라우저 localStorage). 잘못된 값은 기본값으로 바꾼다.

export const ACCENTS = ["#7cc4ff", "#8ea2ff", "#5eead4", "#ffb86b"] as const;
export const REFRESH = [10, 30, 60] as const;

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

const RED = "#ff8a78";
const BLUE = "#7aa2ff";

/** 상승·하락 색. 설정에서 반대로 바꿀 수 있다. */
export function toneColors(colors: Settings["colors"]): { up: string; down: string } {
  return colors === "kr" ? { up: RED, down: BLUE } : { up: BLUE, down: RED };
}

export function toggleFavorite(favs: string[], market: string): string[] {
  return favs.includes(market) ? favs.filter((m) => m !== market) : [...favs, market];
}
