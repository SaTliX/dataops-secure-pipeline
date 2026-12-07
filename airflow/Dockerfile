# Airflow image with the pipeline dependencies baked in, pinned, and isolated
# in their own virtual environment. Nothing is installed at container start.
FROM apache/airflow:3.2.1-python3.12

COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/pipeline-venv \
 && /opt/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
