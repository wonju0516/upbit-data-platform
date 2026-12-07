import { describe, expect, it } from "vitest";
import {
  agoText,
  type Candle,
  candleFreshness,
  formatPrice,
  freshness,
  niceTicks,
  priceRange,
  scaleY,
} from "./chart";

const c = (low: number, high: number): Candle => ({
  minute_start: "2026-12-06T07:00:00+00:00",
  open: low,
  high,
  low,
  close: high,
  volume: 1,
  notional: high,
  trade_count: 1,
  is_filled: false,
  has_gap: false,
});

describe("priceRange", () => {
  it("pads the min and max", () => {
    expect(priceRange([c(100, 110), c(95, 105)])).toEqual([94.25, 110.75]);
  });
  it("handles empty and flat input", () => {
    expect(priceRange([])).toEqual([0, 1]);
    expect(priceRange([c(200, 200)])).toEqual([198, 202]);
    expect(priceRange([c(0, 0)])).toEqual([-1, 1]);
  });
});

describe("scaleY", () => {
  it("puts high values at the top", () => {
    expect(scaleY(110, [100, 110], 200)).toBe(0);
    expect(scaleY(100, [100, 110], 200)).toBe(200);
  });
});

describe("niceTicks", () => {
  it("uses 1-2-5 steps inside the range", () => {
    expect(niceTicks(94.25, 110.75)).toEqual([95, 100, 105, 110]);
    expect(niceTicks(0.00031, 0.00039)).toEqual([0.00032, 0.00034, 0.00036, 0.00038]);
  });
  it("does not loop on a bad range", () => {
    expect(niceTicks(5, 5)).toEqual([5]);
    expect(niceTicks(5, 1)).toEqual([5]);
  });
});

describe("formatPrice", () => {
  it("follows the price size", () => {
    expect(formatPrice(140000000.5)).toBe("140,000,001");
    expect(formatPrice(12.345)).toBe("12.35");
    expect(formatPrice(0.000385)).toBe("0.000385");
    expect(formatPrice(null)).toBe("-");
    expect(formatPrice(NaN)).toBe("-");
  });
});

describe("freshness", () => {
  const now = Date.parse("2026-12-06T07:05:00Z");
  it("grades the live price in seconds", () => {
    expect(freshness("2026-12-06T07:04:30Z", now)).toEqual({ seconds: 30, level: "ok" });
    expect(freshness("2026-12-06T07:02:00Z", now)).toEqual({ seconds: 180, level: "late" });
    expect(freshness("2026-12-06T06:50:00Z", now).level).toBe("stale");
  });
  it("lets confirmed candles be about five minutes late", () => {
    expect(candleFreshness("2026-12-06T07:00:00Z", now)).toEqual({ seconds: 300, level: "ok" });
    expect(candleFreshness("2026-12-06T06:55:00Z", now)).toEqual({ seconds: 600, level: "late" });
    expect(candleFreshness("2026-12-06T06:00:00Z", now).level).toBe("stale");
  });
  it("says seconds under two minutes", () => {
    expect(agoText(null)).toBe("데이터 없음");
    expect(agoText(-3)).toBe("0초 전");
    expect(agoText(45)).toBe("45초 전");
    expect(agoText(300)).toBe("5분 전");
  });
  it("treats missing or broken times as stale", () => {
    expect(freshness(null, now)).toEqual({ seconds: null, level: "stale" });
    expect(freshness("not a time", now)).toEqual({ seconds: null, level: "stale" });
  });
});
