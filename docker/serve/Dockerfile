# 화면용 복사 잡(pipelines/serve_sync.py) 이미지. 운영 Spark 이미지에 psycopg만 더한다.
# 운영 태그(upbit-spark:local)는 건드리지 않고 upbit-serve-sync:local로 따로 만든다.
#   docker build -f docker/serve/Dockerfile -t upbit-serve-sync:local .
FROM upbit-spark:local
USER root
COPY docker/serve/requirements.txt /tmp/serve-requirements.txt
RUN python3 -m pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/serve-requirements.txt \
    && rm /tmp/serve-requirements.txt
COPY pipelines/ /app/pipelines/
COPY api/schema.sql /app/api/schema.sql
USER spark
