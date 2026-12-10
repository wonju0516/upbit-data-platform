#!/usr/bin/env bash
# 커밋 전 검사를 한 번에 (docs/RULES.md 3.4절)
#   ./verify.sh            push 안 한 커밋까지 검사
#   VERIFY_RANGE=a..b ./verify.sh   검사할 커밋 범위를 직접 지정 (CI)
set -u
cd "$(dirname "$0")"
. .githooks/_python.sh
# 프로젝트 venv가 있으면 그것을 쓴다 (docs/RULES.md 5절)
if [ -x .venv/bin/python ]; then PY=.venv/bin/python; fi
RUFF=""
if [ -x .venv/bin/ruff ]; then RUFF=.venv/bin/ruff; elif command -v ruff >/dev/null 2>&1; then RUFF=ruff; fi
if [ -z "$PY" ]; then
  echo "[verify] Python 3.9 이상이 없습니다" >&2
  exit 1
fi
fail=0
step() { echo "== $1"; }

step "1/7 린트 (ruff check)"
if [ -n "$RUFF" ]; then
  "$RUFF" check tools tests pipelines docker ingest dags api features ml || fail=1
else
  echo "   ruff 없음: 건너뜀 (.venv에 env/requirements.txt 설치 전). CI에서는 실행됨"
fi

step "2/7 포맷 (ruff format --check)"
if [ -n "$RUFF" ]; then
  "$RUFF" format --check tools tests pipelines docker ingest dags api features ml || fail=1
else
  echo "   ruff 없음: 건너뜀"
fi

step "3/7 테스트"
"$PY" -m unittest discover -s tests/unit || fail=1

step "4/7 원장"
"$PY" tools/validate_ledger.py || fail=1
"$PY" tools/check_records.py || fail=1

step "5/7 웹 (ESLint · Prettier · tsc · Vitest, docs/RULES.md 5절)"
if [ -d web/node_modules ] && command -v npm >/dev/null 2>&1; then
  (cd web && npm run --silent lint && npm run --silent format:check \
    && npm run --silent typecheck && npm run --silent test) || fail=1
else
  echo "   web/node_modules 없음: 건너뜀 (cd web && npm ci). CI에서는 실행됨"
fi

step "6/7 커밋 메시지"
if [ -n "${VERIFY_RANGE:-}" ]; then
  RANGE="$VERIFY_RANGE"
elif git rev-parse --abbrev-ref '@{u}' >/dev/null 2>&1; then
  RANGE="@{u}..HEAD"
else
  RANGE="HEAD --not --remotes"
fi
echo "   범위: $RANGE"
"$PY" tools/check_commit_msg.py --range "$RANGE" || fail=1

step "7/7 비밀값 전수 검사 (git 기록 전체, 13 C-063)"
"$PY" tools/secret_scan.py || fail=1

if [ "$fail" -ne 0 ]; then
  echo "[verify] 실패" >&2
  exit 1
fi
echo "[verify] 통과"
