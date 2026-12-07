// 마켓 아이콘. 로고 그림을 받지 않고 코드에서 글자 두 개와 색을 만든다.
// 새로 상장된 마켓도 목록(/api/markets)에 들어오는 순간 같은 규칙으로 아이콘이 생긴다.
// 업비트·프로젝트 로고는 약관상 쓰지 않는다(AGENTS 9).

/** 시안의 네 가지 타일 색(배경, 글자). */
export const TONES = [
  ["rgba(91,140,255,.2)", "#9db6ff"],
  ["rgba(56,200,240,.18)", "#7fdcf5"],
  ["rgba(61,219,176,.18)", "#7eecc9"],
  ["rgba(246,184,78,.18)", "#f8cf86"],
] as const;

/** KRW-BTC → BT, KRW-0G → 0G, KRW-O → O */
export function coinMark(market: string): string {
  return market.replace(/^KRW-/, "").slice(0, 2);
}

/** 같은 마켓은 늘 같은 색. 코드 글자로 만든 수(문자열 해시)로 고른다. */
export function coinTone(market: string): { bg: string; fg: string } {
  let h = 0;
  for (const ch of market) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  const [bg, fg] = TONES[h % TONES.length];
  return { bg, fg };
}
