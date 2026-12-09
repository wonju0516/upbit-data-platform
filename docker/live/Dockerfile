# 화면 실시간 현재가 복사 이미지 (pipelines/serve_live.py, 09 M90). 기반 이미지는 수집기와 같음(09 9-1절)
FROM python:3.13.17-slim-bookworm@sha256:e32be0e55814a08977501ca863271d9bd02443710db8f2afaf8372e2c4508530

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY env/requirements.txt env/requirements.txt
# 필요한 두 개만 설치 (버전은 env/requirements.txt 한 곳에서 관리)
RUN grep -E '^(confluent-kafka|psycopg\[binary\])==' env/requirements.txt > /tmp/req.txt \
 && pip install --no-cache-dir -r /tmp/req.txt \
 && useradd -u 1000 -m live
COPY api/schema.sql api/schema.sql
COPY pipelines/serve_live.py pipelines/serve_live.py
COPY pipelines/serve_live_1m.py pipelines/serve_live_1m.py
COPY pipelines/gap_fill_b.py pipelines/gap_fill_b.py
USER live
ENTRYPOINT ["python", "pipelines/serve_live.py"]
