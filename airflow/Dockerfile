# Airflow image with the pipeline dependencies baked in, pinned, and isolated
# in their own virtual environment. Nothing is installed at container start.
FROM apache/airflow:3.2.1-python3.12

USER root
RUN mkdir -p /opt/pipeline-venv /opt/airflow/dbt \
 && chown airflow:0 /opt/pipeline-venv /opt/airflow/dbt \
 && chmod 775 /opt/airflow/dbt
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/pipeline-venv \
 && /opt/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
