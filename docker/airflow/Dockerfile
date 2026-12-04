# 사용자 확정(2026-12-03): 보안 수정 패키지만 2주 대기 예외.
FROM apache/airflow:3.4.0-python3.12@sha256:dd2203c53aecbd5c8d4488d6c46852d4ffe656aa812b9bc6e26136c59b9d2b5f

# 다른 패키지를 해결/교체하지 않는다. 이미지의 나머지 공식 고정 구성을 유지한다.
ADD --chmod=644 --checksum=sha256:22ec1f5b3233703b982d97f112ede9595b51239f4adcadba0379b9ef070fa87e https://files.pythonhosted.org/packages/6b/24/84ed25a1c72e5d976954c733aa4047ebbf625b10eed3a48c9ef6622693f4/apache_airflow_providers_standard-1.22.0-py3-none-any.whl /tmp/apache_airflow_providers_standard-1.22.0-py3-none-any.whl
RUN pip list --format=json > /tmp/pip-before.json \
 && pip install --no-cache-dir --no-deps /tmp/apache_airflow_providers_standard-1.22.0-py3-none-any.whl \
 && pip check \
 && python -c 'import importlib.metadata as m; assert m.version("apache-airflow")=="3.4.0"; assert m.version("apache-airflow-providers-standard")=="1.22.0"'
