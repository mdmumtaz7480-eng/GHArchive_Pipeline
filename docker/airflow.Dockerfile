FROM apache/airflow:2.10.5-python3.11

# Pipeline libraries live in Airflow's own environment.
# minio = S3-compatible client, pyarrow = JSON->Parquet, duckdb = warehouse loader.
RUN pip install --no-cache-dir \
    minio==7.2.15 \
    pyarrow==18.1.0 \
    duckdb==1.1.3 \
    requests==2.32.3

# dbt lives in its OWN virtualenv so its dependencies never clash with Airflow's.
# The DAG calls /opt/dbt-venv/bin/dbt from a BashOperator.
USER root
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir \
    dbt-core==1.8.9 \
    dbt-duckdb==1.8.4 \
    duckdb==1.1.3 \
 && chown -R airflow:root /opt/dbt-venv
USER airflow
