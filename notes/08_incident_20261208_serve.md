# 장애 보고: 화면 복사 1시간 30분 정지 (2026-12-08)

원장 `R20261208-103004-754101`, 14 T-028, 09 M106.

## 무엇이
- 17:50 ~ 19:20 KST, 노트북 화면 DB의 확정 캔들(`serve_candle_1m`·`serve_orderbook_1m`)과 현재가(`serve_ticker_live`)가 갱신되지 않음. 수집·Kafka·Bronze·Silver·Gold·실시간 1분 집계·예측은 정상.
- 경보가 울리지 않았고, 사용자 질문에 답하며 점검하다 발견.

## 왜
1. 08:50 UTC 쯤 PC → 노트북(Tailscale) 연결이 끊겨 serve-sync·serve-live가 `server closed the connection unexpectedly`로 끝나고 다시 시작함. 끊긴 원인은 모름(같은 시각 Mac을 거쳐 노트북으로 학습셋 69MB를 보내던 중, 관련 여부 확인 안 함).
2. 노트북 DB는 serve-sync의 옛 연결이 끊긴 줄 모르고, INSERT 트랜잭션(행 잠금)을 쥔 채 클라이언트 입력을 1시간 30분 기다림(TCP keepalive 없음).
3. 다시 뜬 두 컨테이너는 시작할 때 표 정의를 실행하는데, 그 안의 `ALTER TABLE`이 위 잠금에 막혀 끝없이 기다림(잠금 대기 제한 없음).

## 어떻게 고쳤나
- 옛 연결 2개를 `pg_terminate_backend`로 끊음 → 두 컨테이너가 바로 이어서 씀.
- 12-08 하루를 다시 복사(`serve_sync.py --day`, 44.9초)해 빠진 67분을 채움.
- 재발 방지: DB에 TCP keepalive(60초 뒤 10초 간격 6번, 약 2분 안에 끊긴 연결을 닫음), 표 정의 첫 줄 `lock_timeout = 30s`(잠금을 못 얻으면 오류로 끝나 컨테이너가 다시 시도).

## 남은 것
- 화면 표가 멈췄을 때 울리는 경보(지금 경보는 Gold·수집 기준).
- 연결이 왜 끊겼는지.
