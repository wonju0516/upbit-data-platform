import { describe, expect, it } from "vitest";
import {
  changePct,
  direction,
  formatChange,
  formatKrwShort,
  formatRisk,
  riskLevel,
  sparkPath,
} from "./market";
import { href, parseHash } from "./route";
import {
  DEFAULTS,
  LIVE_PRICE_MS,
  parseSettings,
  REFRESH,
  toggleFavorite,
  toneColors,
} from "./settings";

describe("changePct", () => {
  it("uses first and last real values", () => {
    expect(changePct([100, null, 105, 110])).toBeCloseTo(10);
    expect(changePct([null, 200, 190])).toBeCloseTo(-5);
  });
  it("is null without enough data or a zero base", () => {
    expect(changePct(null)).toBeNull();
    expect(changePct([100])).toBeNull();
    expect(changePct([null, null])).toBeNull();
    expect(changePct([0, 5])).toBeNull();
  });
});

describe("formatChange", () => {
  it("always carries an arrow, not just color", () => {
    expect(formatChange(1.916)).toBe("▲ +1.92%");
    expect(formatChange(-0.64)).toBe("▼ -0.64%");
    expect(formatChange(0.001)).toBe("0.00%");
    expect(formatChange(null)).toBe("-");
    expect(direction(null)).toBe("flat");
  });
});

describe("formatKrwShort", () => {
  it("shortens to 억 and 만", () => {
    expect(formatKrwShort(840_000_000)).toBe("8.4억");
    expect(formatKrwShort(12_345_678)).toBe("1,235만");
    expect(formatKrwShort(9_999)).toBe("9,999");
    expect(formatKrwShort(null)).toBe("-");
    expect(formatKrwShort(Number.NaN)).toBe("-");
  });
});

describe("sparkPath", () => {
  it("maps high to the top and skips gaps", () => {
    expect(sparkPath([1, null, 3], 10, 10, 0)).toBe("M0.0 10.0 L10.0 0.0");
  });
  it("draws flat lines in the middle and refuses short input", () => {
    expect(sparkPath([5, 5], 10, 10, 0)).toBe("M0.0 5.0 L10.0 5.0");
    expect(sparkPath([5], 10, 10)).toBe("");
    expect(sparkPath(undefined, 10, 10)).toBe("");
  });
});

describe("parseSettings", () => {
  it("falls back to defaults for broken or unknown values", () => {
    expect(parseSettings(null)).toEqual(DEFAULTS);
    expect(parseSettings("{not json")).toEqual(DEFAULTS);
    expect(parseSettings("[1,2]")).toEqual(DEFAULTS);
    expect(parseSettings('{"colors":"x","accent":"#000","refreshSec":5}')).toEqual(DEFAULTS);
  });
  it("keeps valid values and drops bad or repeated markets", () => {
    const s = parseSettings(
      '{"colors":"us","accent":"#3ddbb0","refreshSec":10,"favorites":["KRW-BTC","btc","KRW-BTC",3,"KRW-ETH"]}',
    );
    expect(s).toEqual({
      colors: "us",
      accent: "#3ddbb0",
      refreshSec: 10,
      favorites: ["KRW-BTC", "KRW-ETH"],
    });
  });
});

describe("toneColors and favorites", () => {
  it("swaps up and down colors", () => {
    const kr = toneColors("kr");
    const us = toneColors("us");
    expect([kr.up, kr.down]).toEqual(["#ff8d9b", "#7ea2ff"]);
    expect([us.up, us.down, us.upBg, us.downBg]).toEqual([kr.down, kr.up, kr.downBg, kr.upBg]);
  });
  it("toggles a market in and out", () => {
    expect(toggleFavorite(["KRW-BTC"], "KRW-ETH")).toEqual(["KRW-BTC", "KRW-ETH"]);
    expect(toggleFavorite(["KRW-BTC", "KRW-ETH"], "KRW-BTC")).toEqual(["KRW-ETH"]);
  });
});

describe("parseHash", () => {
  it("reads each page and round-trips", () => {
    for (const r of [
      { page: "overview" },
      { page: "markets" },
      { page: "markets", q: "비트" },
      { page: "markets", fav: true },
      { page: "settings" },
      { page: "market", market: "KRW-BTC" },
    ] as const) {
      expect(parseHash(href(r))).toEqual(r);
    }
  });
  it("sends unknown or unsafe paths to the overview", () => {
    expect(parseHash("")).toEqual({ page: "overview" });
    expect(parseHash("#/market/krw-btc")).toEqual({ page: "overview" });
    expect(parseHash("#/market/KRW-BTC/../x")).toEqual({ page: "overview" });
    expect(parseHash("#/nope")).toEqual({ page: "overview" });
    expect(parseHash("#/markets?f=x&q=%20")).toEqual({ page: "markets" });
  });
});

describe("현재가 조회 간격", () => {
  it("DB 반영 간격(2초)과 같고 차트 조회 간격보다 짧다", () => {
    expect(LIVE_PRICE_MS).toBe(2000);
    expect(LIVE_PRICE_MS).toBeLessThan(Math.min(...REFRESH) * 1000);
  });
});

describe("riskLevel·formatRisk", () => {
  it("구간 경계와 빈 값", () => {
    expect(riskLevel(0.5)).toBe("high");
    expect(riskLevel(0.4999)).toBe("mid");
    expect(riskLevel(0.25)).toBe("mid");
    expect(riskLevel(0.2499)).toBe("low");
    expect(riskLevel(0)).toBe("low");
    expect(riskLevel(null)).toBe("none");
    expect(riskLevel(Number.NaN)).toBe("none");
  });
  it("정수 %로 보이고 빈 값은 -", () => {
    expect(formatRisk(0.834)).toBe("83%");
    expect(formatRisk(0.005)).toBe("1%");
    expect(formatRisk(undefined)).toBe("-");
  });
});
