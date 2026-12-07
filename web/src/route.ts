// 주소 # 뒤로 화면을 고른다(라우터 라이브러리 없음).

export type Route =
  | { page: "overview" }
  | { page: "markets"; q?: string; fav?: true }
  | { page: "market"; market: string }
  | { page: "settings" };

export function parseHash(hash: string): Route {
  const h = hash.replace(/^#\/?/, "");
  const [path, query = ""] = h.split("?", 2);
  if (path === "markets") {
    const p = new URLSearchParams(query);
    const q = (p.get("q") ?? "").trim().slice(0, 40);
    return { page: "markets", ...(q ? { q } : {}), ...(p.get("f") === "fav" ? { fav: true } : {}) };
  }
  if (path === "settings" && !query) return { page: "settings" };
  const m = /^market\/(KRW-[A-Z0-9]+)$/.exec(h);
  if (m) return { page: "market", market: m[1] };
  return { page: "overview" };
}

export function href(r: Route): string {
  if (r.page === "market") return `#/market/${r.market}`;
  if (r.page === "markets") {
    const p = new URLSearchParams();
    if (r.q) p.set("q", r.q);
    if (r.fav) p.set("f", "fav");
    const s = p.toString();
    return s ? `#/markets?${s}` : "#/markets";
  }
  return r.page === "overview" ? "#/" : `#/${r.page}`;
}
