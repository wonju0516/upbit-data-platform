# 노트북 학습 컨테이너: PC Spark가 만든 학습셋(Parquet)으로 LightGBM 등을 학습·평가한다(09 서버 배치).
#   docker build -f docker/ml/Dockerfile -t upbit-ml:local .
#   docker run --rm --memory 6g --cpus 8 -v <학습셋 폴더>:/data upbit-ml:local --data /data/<버전>
# 기반은 화면 API와 같은 고정 이미지. LightGBM은 OpenMP(libgomp1)가 필요하다.
FROM python:3.14.9-slim-bookworm@sha256:945c2676dc2b18e0c1f16879244122c57c0ffede60006bf3df159c507a31bcae
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10002 ml
COPY docker/ml/requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt
COPY ml/metrics.py ml/plan.py ml/train_lgbm.py ml/train_wf.py ml/serve_data.py ml/train_daily.py ml/live.py /app/ml/
COPY features/v1.py features/v2.py /app/features/
WORKDIR /app
USER ml
ENTRYPOINT ["python", "/app/ml/train_lgbm.py"]
