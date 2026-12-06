// 주소 # 뒤로 화면을 고른다(라우터 라이브러리 없음).

export type Route =
  | { page: "overview" }
  | { page: "markets" }
  | { page: "market"; market: string }
  | { page: "settings" };

export function parseHash(hash: string): Route {
  const h = hash.replace(/^#\/?/, "");
  if (h === "markets") return { page: "markets" };
  if (h === "settings") return { page: "settings" };
  const m = /^market\/(KRW-[A-Z0-9]+)$/.exec(h);
  if (m) return { page: "market", market: m[1] };
  return { page: "overview" };
}

export function href(r: Route): string {
  if (r.page === "market") return `#/market/${r.market}`;
  return r.page === "overview" ? "#/" : `#/${r.page}`;
}
