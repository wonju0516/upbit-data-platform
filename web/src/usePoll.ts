import { useEffect, useState } from "react";

export type Poll<T> = { data: T | null; error: string | null; loading: boolean };

const LOADING = { data: null, error: null, loading: true };

/** key가 바뀌면 다시 받고, everyMs마다 새로 받는다. 실패해도 같은 key의 마지막 값은 남긴다. */
export function usePoll<T>(load: () => Promise<T>, key: string, everyMs: number): Poll<T> {
  const [state, setState] = useState<Poll<T> & { key: string }>({ key, ...LOADING });
  useEffect(() => {
    let alive = true;
    const run = () =>
      load().then(
        (data) => alive && setState({ key, data, error: null, loading: false }),
        (e: unknown) =>
          alive &&
          setState((s) => ({
            key,
            data: s.key === key ? s.data : null,
            error: String(e),
            loading: false,
          })),
      );
    run();
    const t = setInterval(run, everyMs);
    return () => {
      alive = false;
      clearInterval(t);
    };
    // load는 key로 바뀜을 알린다
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, everyMs]);
  return state.key === key ? state : LOADING;
}

/** 지금 시각을 everyMs마다 새로 준다(렌더 안에서 Date.now를 부르지 않게). */
export function useNow(everyMs: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), everyMs);
    return () => clearInterval(t);
  }, [everyMs]);
  return now;
}
