import { useState } from "react";
import type { Shared } from "./App";
import { ACCENTS, DEFAULTS, REFRESH, type Settings } from "./settings";
import { Card, CardHead } from "./ui";

export function SettingsPage(s: Shared) {
  const st = s.settings;
  const set = (patch: Partial<Settings>) => s.setSettings({ ...st, ...patch });
  const [add, setAdd] = useState("");
  const code = add.trim().toUpperCase();
  const known = s.markets.some((m) => m.market === code);
  const name = (m: string) => s.markets.find((x) => x.market === m)?.korean_name ?? "";

  return (
    <>
      <header className="page-head rise">
        <div>
          <p className="sub">이 브라우저에만 저장됩니다</p>
          <h1>설정</h1>
        </div>
      </header>
      <div className="split">
        <Card className="half" delay={0.08}>
          <CardHead title="보기 설정" sub="바꾸면 바로 적용됩니다" />
          <fieldset className="field">
            <legend>가격 변동 색</legend>
            <label className="opt">
              <input
                type="radio"
                name="clr"
                checked={st.colors === "kr"}
                onChange={() => set({ colors: "kr" })}
              />
              상승 <span className="tone-up">붉은색 ▲</span>, 하락{" "}
              <span className="tone-down">푸른색 ▼</span>
              (한국식)
            </label>
            <label className="opt">
              <input
                type="radio"
                name="clr"
                checked={st.colors === "us"}
                onChange={() => set({ colors: "us" })}
              />
              반대로 (상승 푸른색, 하락 붉은색)
            </label>
          </fieldset>
          <fieldset className="field">
            <legend>포인트 색</legend>
            <div className="swatches">
              {ACCENTS.map((a) => (
                <label key={a} className="swatch" style={{ background: a }}>
                  <input
                    type="radio"
                    name="accent"
                    aria-label={`포인트 색 ${a}`}
                    checked={st.accent === a}
                    onChange={() => set({ accent: a })}
                  />
                </label>
              ))}
            </div>
          </fieldset>
          <label className="field">
            <span className="legend">화면 갱신 주기</span>
            <select
              value={st.refreshSec}
              onChange={(e) =>
                set({ refreshSec: Number(e.target.value) as Settings["refreshSec"] })
              }
            >
              {REFRESH.map((r) => (
                <option key={r} value={r}>
                  {r}초
                </option>
              ))}
            </select>
          </label>
          <p className="sub">복사 잡이 60초마다 새 분을 넣으므로 30초면 충분합니다.</p>
          <div>
            <button
              type="button"
              className="btn ghost"
              onClick={() => s.setSettings({ ...DEFAULTS, favorites: st.favorites })}
            >
              보기 설정 되돌리기
            </button>
          </div>
        </Card>

        <Card className="half" delay={0.16}>
          <CardHead title="관심 마켓" sub="개요 화면 위쪽에 먼저 보여 줍니다" />
          <div className="tags">
            {st.favorites.map((m) => (
              <span key={m} className="tag">
                {name(m)} <span className="sub">{m}</span>
                <button type="button" aria-label={`${m} 빼기`} onClick={() => s.toggleFav(m)}>
                  ×
                </button>
              </span>
            ))}
            {st.favorites.length === 0 && (
              <p className="sub">아직 없습니다. 마켓 목록의 ☆로도 넣을 수 있습니다.</p>
            )}
          </div>
          <form
            className="add"
            onSubmit={(e) => {
              e.preventDefault();
              if (known && !st.favorites.includes(code)) s.toggleFav(code);
              setAdd("");
            }}
          >
            <label className="field">
              <span className="legend">마켓 추가</span>
              <input
                type="search"
                placeholder="예: KRW-ADA"
                value={add}
                onChange={(e) => setAdd(e.target.value)}
                list="market-codes"
              />
            </label>
            <datalist id="market-codes">
              {s.markets.map((m) => (
                <option key={m.market} value={m.market}>
                  {m.korean_name}
                </option>
              ))}
            </datalist>
            <button type="submit" className="btn" disabled={!known || st.favorites.includes(code)}>
              추가
            </button>
          </form>
          {code && !known && <p className="sub">목록에 없는 마켓입니다.</p>}
        </Card>
      </div>
    </>
  );
}
