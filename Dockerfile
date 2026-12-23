FROM mirror.gcr.io/library/python:3.12-slim-bookworm AS client
WORKDIR /app
RUN pip install --no-cache-dir "confluent-kafka>=2.8,<3" "dbt-core~=1.12.0" "dbt-snowflake~=1.12.0" "fakesnow[server]==0.14.2" pyarrow
COPY payments payments
COPY dbt dbt

FROM mirror.gcr.io/library/python:3.12-slim-bookworm AS stream
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==4.3.0
COPY payments payments
COPY scripts scripts
COPY tests/streaming tests/streaming
ENV PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell"

FROM mirror.gcr.io/apache/airflow:3.4.1-python3.12 AS scheduler
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "astronomer-cosmos==1.16.1" && python -m venv /opt/airflow/warehouse && /opt/airflow/warehouse/bin/pip install --no-cache-dir "dbt-core~=1.12.0" "dbt-snowflake~=1.12.0" pyarrow
COPY --chown=airflow:root payments /opt/airflow/payments
COPY --chown=airflow:root dbt /opt/airflow/dbt
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root scripts/check_dag.py /opt/airflow/scripts/check_dag.py
