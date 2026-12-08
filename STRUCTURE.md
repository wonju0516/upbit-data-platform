# STRUCTURE.md — 저장소 지도

## 읽는 순서

| 누가 | 순서 |
|---|---|
| 사람 | `README.md` → `docs/01_초기기획서.md` → `STATE.md` → 필요한 단계의 기준 문서 |
| AI 에이전트 | `AGENTS.md` → `STATE.md` → `docs/09_결정현황.md` → `docs/RULES.md` → 작업 단계의 기준 문서 |

## 폴더

`(예정)`은 아직 비어 있고, `git 밖`은 커밋하지 않습니다.

```
upbit-data-platform/
├── AGENTS.md              에이전트·사람 공통 진입점
├── CLAUDE.md              AGENTS·RULES·STATE를 자동으로 읽게 하는 세 줄
├── README.md              프로젝트 소개
├── STATE.md               진행 기록 (지금, 다음 할 일, 결정, 열린 질문)
├── STRUCTURE.md           이 문서
├── verify.sh              커밋 전 검사 한 번에
├── .env.example           비밀값 이름만 (실제 값은 .env, git 밖)
├── docs/                  설계 문서 01~12, 13 협업 기록(실수), 14 트러블슈팅(장애), RULES, LEDGER_SCHEMA, 아키텍처 그림(.svg·.excalidraw)
├── experiments/LEDGER.tsv 측정 원장 (append-only, 코드가 씀)
├── env/                   Python 환경 선언(예정), 하드웨어 실측 hw-YYYYMMDD.md
├── tools/                 훅 본체·원장 도구 (Python 표준 라이브러리만)
├── .githooks/             commit-msg, pre-commit (sh → tools/)
├── .github/               CI, PR·이슈 템플릿
├── tests/unit/            도구·코드 단위 테스트
├── tests/scenarios/       장애 시험 T01~T20 재현 스크립트 (예정)
├── ingest/                수집기, Market Poller (예정)
├── pipelines/             Bronze·Silver·Gold·대사 Spark 잡 (예정)
├── dags/                  Airflow 일일 배치 (예정)
├── dashboards/            Grafana 대시보드 JSON
├── docker/                Docker Compose (예정)
├── api/                   FastAPI 조회 API(app.py)와 serve_* 표 정의(schema.sql)
├── web/                   React 화면(Vite). 검사는 verify.sh 5단계
├── features/ ml/ serving/ ML 단계 (예정)
├── notes/                 사람이 읽는 측정 요약 (원장 run_id를 적음)
├── data/                  수집 원본·산출물 (git 밖)
└── _private/              개인 메모, 이 PC의 환경 정보 LOCAL.md (git 밖)
```

## 단계별 기준 문서

| 단계 | 이 순서로 따름 | 만드는 곳 | 커밋 scope |
|---|---|---|---|
| 0 프로파일링 | 09 → 07(0단계) → 04(원천 필드) | `ingest/`, `notes/`, 원장 | `ingest` |
| 1 수집 → Kafka → Bronze | 09 2·3절 → 04(2·3절) → 06(T06·T07·T11~T13·T18·T19) | `ingest/`, `docker/`, `pipelines/` | `ingest` `kafka` `bronze` |
| 2 모니터링 | 09 1절 → 06(3절) | `dashboards/`, `docker/` | `monitor` |
| 3 Silver | 09 4절 → 04(4절) → 06(T01~T03) | `pipelines/` | `silver` |
| 4 Gold + 대사 | 09 5·9-2절 → 04(5절) → 06(1절, T04·T05·T20) | `pipelines/`, `dags/` | `gold` `recon` `infra` |
| 5 서빙 → 화면 | 09 → 04(7절) → 05(7절) | `api/`, `web/` | `serve` `web` |
| 6 2주 운영 | 06(3-0·3-1·4·5절) | `notes/` | `docs` |

## 큰 실수를 막는 체크리스트

| 확인 | 어기면 생기는 일 |
|---|---|
| 커밋 전에 `./verify.sh` | CI에서 실패하고 이슈가 생김 |
| `data/`·데이터 파일이 스테이징되지 않았나 | 업비트 약관 위반 (데이터 배포) |
| `.env`·웹훅 주소·비밀번호가 파일에 없나 | 비밀값 노출 |
| 측정을 원장(`tools/ledger.py`)으로 남겼나 | 결과의 출처를 증명할 수 없음 |
| 09와 다른 이름·테이블을 만들지 않았나 | 문서와 코드가 어긋남 |
| 측정 결과를 `record` 커밋으로 따로 남겼나 | 결과와 코드 계보가 섞임 |
| 커밋 메시지·파일에 IP·계정·이메일·PC 경로가 없나 | 개인 정보가 기록에 남음 |

## 이름 규칙

| 대상 | 규칙 | 예 |
|---|---|---|
| 커밋 | `<type>(<scope>): <제목>` | `feat(ingest): 0단계 호가 수집 스크립트를 추가한다` |
| 측정 ID | `R<YYYYMMDD>-<HHMMSS>-<hex6>` | `R20261126-031500-a1b2c3` |
| 설계 문서 | `docs/<두 자리 번호>_<이름>.md` | `docs/09_결정현황.md` |
| 하드웨어 기록 | `env/hw-YYYYMMDD.md` | `env/hw-20261125.md` |
| 테이블 | `<계층>_<대상>` (04 문서 0절) | `silver_trade`, `fact_candle_1m` |

## 건수 대사 저장

- `pipelines/recon_row_count.py`: 기존 Silver·Gold 검사 집계를 재사용하는 독립 Delta 저장 배치(G-010·011·012). 입력 범위·집계는 `silver_check.py`·`gold_check.py`의 공용 함수.
- `tests/unit/test_recon_row_count.py`: 0건·불일치·날짜·재실행 정책 단위 시험.
- `tests/scenarios/recon_row_count_cases.py`: 임시 Delta 폴더에서 날짜 경계·당일 덮어쓰기·다른 날 보존·입력 버전 고정·읽기 실패 시험.
- `tools/run_checks.py --date <날짜> recon-cases` / `recon`: 기존 감시·작업 표시로 시험 및 저장 배치 실행. 두 배치는 이미지의 기존 `spark` 사용자로 실행하며 HDFS 권한은 바꾸지 않음.

## 수집기 2대 시험·ML 탐색 (2026-12-08)

- `docker/compose.yml` `collector-b`(profile `collector-b`): 시험용 두 번째 수집기. `ingest/producer.py --topic-prefix=test-b.`로 시험 토픽에만 씀(운영 토픽·Bronze와 섞이지 않음), 상태·버퍼는 `data/ingest-b/`.
- `tools/gap_overlap.py`·`tests/unit/test_gap_overlap.py`: 두 수집기의 공백 기록을 겹쳐 1대 공백·함께 빈 시간·메운 공백 수를 종류별로 셈(09 D7).
- `ml/train_wf.py --drop-stable --search|--models`: 스테이블코인 제외, 하이퍼파라미터 탐색(`ml/plan.py` SEARCH_GRID, 20개 이하를 `check_grid`로 막음), 다른 모델 비교. 결과는 노트북 학습셋 폴더의 `wf_result_<tag>.json`(git 밖).
- `notes/07_ml_results.md`: ML 결과 요약(원장 run_id).

## Airflow 일일 배치 (코드 준비·미배포)

- `dags/daily_checks.py`: 노트북 DAG와 Airflow 없이 읽는 순서·의존·날짜·명령 함수. 계산은 PC 실행기.
- `tests/unit/test_daily_checks.py`: 위 순수 함수와 실패 입력 시험. 실제 Airflow 로딩은 의존성이 없으면 SKIP.
- `tools/run_checks.py`: compact·공식 캔들 포함 공용 잠금·메모리 감시·선택적 실패 중단, JSON 최대 커밋률.

- `docker/airflow/Dockerfile`·`compose.yml`: 노트북 LocalExecutor+PostgreSQL 전용 구성. 다른 모니터링과 분리, 각 컨테이너 메모리 상한.
- `docker/airflow/ssh-entry.ps1`·`install-key.ps1`: Windows 전용 키의 고정 진입점·관리자 적용 절차(사용자가 적용). 비밀값/실제 경로는 git 밖에서 전달.
- `tools/ssh_batch.py`·`tests/unit/test_ssh_batch.py`: 허용된 JSON 날짜·검사만 기존 실행기에 전달, 경로/추가 옵션/셸/중복 키 거절.
