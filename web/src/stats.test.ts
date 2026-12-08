import { describe, expect, it } from "vitest";
import type { Market } from "./api";
import { coinMark, coinTone, TONES } from "./coin";
import {
  volumeTop,
  bookSentence,
  breadth,
  lowSpread,
  moveBuckets,
  type Row,
  topShare,
  upCountSeries,
  withChange,
} from "./market";

function m(market: string, closes: number[] | null, extra: Partial<Market> = {}): Row {
  return withChange([
    {
      market,
      korean_name: market,
      english_name: market,
      is_warning: false,
      caution_flags: [],
      close: closes?.at(-1) ?? null,
      candle_close: closes?.at(-1) ?? null,
      price_at: null,
      last_minute: null,
      synced_at: null,
      notional_60m: null,
      closes_60m: closes,
      risk_prob: null,
      risk_minute: null,
      spread_bps: null,
      spread_bps_60m_ago: null,
      ...extra,
    },
  ])[0];
}

describe("coin icon", () => {
  it("uses the code letters so new listings get an icon too", () => {
    expect(coinMark("KRW-BTC")).toBe("BT");
    expect(coinMark("KRW-0G")).toBe("0G");
    expect(coinMark("KRW-O")).toBe("O");
  });
  it("keeps the same color for the same market", () => {
    expect(coinTone("KRW-NEWCOIN")).toEqual(coinTone("KRW-NEWCOIN"));
    const all = new Set(
      ["KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE"].map((x) => coinTone(x).bg),
    );
    for (const bg of all) expect(TONES.map((t) => t[0])).toContain(bg);
  });
});

describe("market stats", () => {
  const rows = [
    m("KRW-A", [100, 106]), // 급등 +6%
    m("KRW-B", [100, 101]), // 상승
    m("KRW-C", [100, 100]), // 보합
    m("KRW-D", [100, 99]), // 하락
    m("KRW-E", [100, 90]), // 급락
    m("KRW-F", null), // 값 없음 → 보합
  ];
  it("counts breadth and buckets", () => {
    expect(breadth(rows)).toEqual({ up: 2, flat: 2, down: 2 });
    expect(moveBuckets(rows)).toEqual({ surge: 1, up: 1, down: 1, plunge: 1 });
  });
  it("aligns close lists at the last minute", () => {
    // 짧은 배열은 끝에 맞춤: X는 [_,100,105], Y는 [100,90,110]
    expect(upCountSeries([m("KRW-X", [100, 105]), m("KRW-Y", [100, 90, 110])])).toEqual([0, 0, 2]);
    expect(upCountSeries([])).toEqual([]);
  });
  it("shares and low spread use only traded markets", () => {
    const t = [
      m("KRW-A", [1, 1], { notional_60m: 300, spread_bps: 9 }),
      m("KRW-B", [1, 1], { notional_60m: 100, spread_bps: 1 }),
      m("KRW-C", [1, 1], { notional_60m: 0, spread_bps: 0.1 }),
      m("KRW-D", [1, 1], { notional_60m: 50, spread_bps: null }),
    ];
    expect(topShare(t, 2).map((x) => [x.row.market, x.share])).toEqual([
      ["KRW-A", 0.75],
      ["KRW-B", 0.25],
    ]);
    expect(lowSpread(t, 5, 2).map((r) => r.market)).toEqual(["KRW-B", "KRW-A"]);
  });
});

describe("volumeTop", () => {
  it("ignores a few huge minutes and empty input", () => {
    const v = [...Array.from({ length: 19 }, () => 10), 1000];
    expect(volumeTop(v)).toBe(1000); // 20개면 95% 위치가 마지막
    expect(volumeTop([...Array.from({ length: 39 }, () => 10), 1000])).toBe(10);
    expect(volumeTop([0, -1])).toBe(1);
  });
});

describe("bookSentence", () => {
  it("says when imbalance and level 1-5 sizes disagree", () => {
    expect(bookSentence(0.241, 0.2217, 0.5892)).toBe(
      "호가 불균형은 +0.241로 0을 넘지만, 1~5호가 잔량은 매도 쪽이 더 많아요.",
    );
    expect(bookSentence(-0.1, 1, 2)).toBe(
      "호가 불균형은 -0.100로 0보다 낮고, 1~5호가 잔량도 매도 쪽이 더 많아요.",
    );
  });
});
