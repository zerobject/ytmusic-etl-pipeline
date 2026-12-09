FROM python:3.15-slim AS py315

FROM apache/airflow:3.4.0

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev gcc \
    && rm -rf /var/lib/apt/lists/*

COPY --from=py315 /usr/local/bin/python3.15 /usr/local/bin/python3.15
COPY --from=py315 /usr/local/lib/python3.15 /usr/local/lib/python3.15
COPY --from=py315 /usr/local/lib/libpython3.15* /usr/local/lib/
RUN ldconfig && mkdir -p /opt/etl_venv && chown -R airflow: /opt/etl_venv

USER airflow

COPY requirements.txt /requirements.txt
RUN python3.15 -m venv /opt/etl_venv && \
    /opt/etl_venv/bin/pip install --upgrade pip && \
    /opt/etl_venv/bin/pip install --no-cache-dir -r /requirements.txt
