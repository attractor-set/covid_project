FROM python:3.11-slim-bookworm

ARG HOST_UID=1000
ARG HOST_GID=1000

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless ca-certificates fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==4.0.1 pandas==2.2.3 \
    matplotlib==3.10.0 seaborn==0.13.2
RUN python -m venv /opt/airflow-venv && \
    /opt/airflow-venv/bin/pip install --no-cache-dir apache-airflow==2.10.5 \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
RUN if ! getent group "$HOST_GID" >/dev/null; then groupadd -g "$HOST_GID" project; fi && \
    if ! getent passwd "$HOST_UID" >/dev/null; then useradd -m -u "$HOST_UID" -g "$HOST_GID" project; fi
ENV PATH="/opt/airflow-venv/bin:$PATH" \
    SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PYSPARK_PYTHON=/usr/local/bin/python \
    MPLBACKEND=Agg \
    MPLCONFIGDIR=/tmp/matplotlib
WORKDIR /workspace
