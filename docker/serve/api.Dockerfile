# 노트북의 조회 API + 화면(web/dist) 이미지. Nginx 없이 uvicorn이 화면도 준다(09 "5단계 화면").
#   docker build -f docker/serve/api.Dockerfile -t upbit-serve-api:local .   (먼저 web에서 npm run build)
# Python 3.14.9: 3.14 계열 최신 수정판 중 공개 2주가 지난 것(3.14.10은 11-24 공개, 09 9-1절 기준)
FROM python:3.14.9-slim-bookworm@sha256:945c2676dc2b18e0c1f16879244122c57c0ffede60006bf3df159c507a31bcae
RUN useradd --system --uid 10001 app
COPY docker/serve/api-requirements.txt /tmp/api-requirements.txt
RUN python -m pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/api-requirements.txt \
    && rm /tmp/api-requirements.txt
COPY api/ /app/api/
COPY web/dist/ /app/web/dist/
WORKDIR /app
USER app
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=4)"
CMD ["uvicorn", "api.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
