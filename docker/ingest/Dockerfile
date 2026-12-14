# GDELT ingestion image (producer, live follower, raw-zone replay, Kafka lag
# monitor, raw-zone inventory).
# Same code the host venv runs; containerized so the K8s/cloud deployment
# can schedule ingestion as a Deployment (follow) or Job (backfill/replay).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY src/ingestion/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && useradd -u 1000 -m ingest
COPY src/common ./src/common
COPY src/storage ./src/storage
COPY src/ingestion ./src/ingestion
COPY src/monitoring ./src/monitoring
USER ingest
ENTRYPOINT ["python", "/app/src/ingestion/gdelt_producer.py"]
CMD ["--follow"]
