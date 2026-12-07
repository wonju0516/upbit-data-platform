import { type CSSProperties, type ReactNode, useState } from "react";
import type { Shared } from "./App";
import { ACCENT_NAMES, ACCENTS, DEFAULTS, REFRESH, type Settings } from "./settings";
import { Card, CardHead, Icon, MarketName, Seg } from "./ui";

function Row(props: { title: string; note: string; delay: number; children: ReactNode }) {
  return (
    <div className="set-row rise" style={{ "--d": `${props.delay}s` } as CSSProperties}>
      <div>
        <div className="set-title">{props.title}</div>
        <div className="mut set-note">{props.note}</div>
      </div>
      <div>{props.children}</div>
    </div>
  );
}

export function SettingsPage(s: Shared) {
  const st = s.settings;
  const set = (patch: Partial<Settings>) => s.setSettings({ ...st, ...patch });
  const [add, setAdd] = useState("");
  const code = add.trim().toUpperCase();
  const known = s.markets.some((m) => m.market === code);
  const find = (m: string) => s.markets.find((x) => x.market === m);
  const tone = (kind: "kr" | "us", title: string, sub: string) => (
    <label className={`tone-opt${st.colors === kind ? " on" : ""}`}>
      <input
        type="radio"
        name="clr"
        checked={st.colors === kind}
        onChange={() => set({ colors: kind })}
      />
      <b>{title}</b>
      <span className="tone-chips">
        <span className={`chip ${kind === "kr" ? "red" : "blue"}`}>▲ +1.2%</span>
        <span className={`chip ${kind === "kr" ? "blue" : "red"}`}>▼ −0.8%</span>
      </span>
      <small className="mut">{sub}</small>
    </label>
  );

  return (
    <>
      <div className="head rise">
        <div>
          <h1>설정</h1>
          <p className="sub">이 브라우저에만 저장돼요.</p>
        </div>
      </div>

      <Card delay={0.08}>
        <CardHead title="보기 설정" sub="바꾸면 바로 적용돼요">
          <button
            type="button"
            className="btn"
            onClick={() => s.setSettings({ ...DEFAULTS, favorites: st.favorites })}
          >
            <Icon name="reset" size={16} />
            보기 설정 되돌리기
          </button>
        </CardHead>
        <Row
          title="가격 변동 색"
          note="오르내림을 구분하는 색이에요. ▲▼ 표시는 색과 함께 항상 나와요."
          delay={0.12}
        >
          <div className="tone-grid" role="radiogroup" aria-label="가격 변동 색">
            {/* 보기 칩은 지금 설정과 상관없이 그 선택지의 색(고정 색)으로 보여 준다 */}
            {tone("kr", "붉은색 상승 · 푸른색 하락", "한국식")}
            {tone("us", "푸른색 상승 · 붉은색 하락", "반대로")}
          </div>
        </Row>
        <Row title="포인트 색" note="선택한 탭과 버튼, 차트 강조에만 써요." delay={0.17}>
          <div className="swatches" role="radiogroup" aria-label="포인트 색">
            {ACCENTS.map((a, i) => (
              <button
                type="button"
                key={a}
                role="radio"
                aria-checked={st.accent === a}
                aria-label={ACCENT_NAMES[i]}
                className={`swatch${st.accent === a ? " on" : ""}`}
                style={{ background: a, "--sw": a } as CSSProperties}
                onClick={() => set({ accent: a })}
              >
                {st.accent === a && <span />}
              </button>
            ))}
          </div>
        </Row>
        <Row title="화면 갱신 주기" note="자동으로 새 데이터를 불러오는 간격이에요." delay={0.22}>
          <Seg
            label="갱신 주기"
            value={st.refreshSec}
            options={REFRESH.map((r) => [r, `${r}초`] as const)}
            onChange={(v) => set({ refreshSec: v })}
          />
          <div className="mut set-hint">복사 잡이 60초마다 새 분을 넣으므로 30초면 충분합니다.</div>
        </Row>
      </Card>

      <Card delay={0.28}>
        <CardHead title="관심 마켓" sub="개요 화면 위쪽에 먼저 보여 줍니다" />
        {st.favorites.length === 0 ? (
          <div className="empty-box">
            <div className="mark soft">
              <Icon name="star" size={20} />
            </div>
            <b>아직 없습니다</b>
            <p className="mut">마켓 목록의 ☆로도 넣을 수 있어요.</p>
          </div>
        ) : (
          <ul className="fav-list">
            {st.favorites.map((m) => {
              const x = find(m);
              return (
                <li key={m}>
                  <div className="fav-row">
                    <MarketName market={m} name={x?.korean_name ?? m} warning={!!x?.is_warning} />
                    <button
                      type="button"
                      className="ib"
                      aria-label={`${m} 빼기`}
                      onClick={() => s.toggleFav(m)}
                    >
                      <Icon name="x" size={16} />
                    </button>
                  </div>
                </li>
              );
            })}
          </ul>
        )}
        <form
          className="add"
          onSubmit={(e) => {
            e.preventDefault();
            if (known && !st.favorites.includes(code)) s.toggleFav(code);
            setAdd("");
          }}
        >
          <label className="add-field">
            <span className="set-label">마켓 추가</span>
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
          <button
            type="submit"
            className="btn pri"
            disabled={!known || st.favorites.includes(code)}
          >
            추가
          </button>
        </form>
        {code && !known && <p className="mut">목록에 없는 마켓입니다.</p>}
      </Card>
    </>
  );
}
