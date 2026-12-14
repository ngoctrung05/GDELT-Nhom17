# Spark 3.5.5 runtime for the GDELT lake/streaming jobs.
#   - Iceberg Spark runtime + AWS bundle (S3FileIO: LocalStack / S3-compatible)
#   - Iceberg GCP bundle (GCSFileIO: Google Cloud Storage on GKE)
#   - Hadoop GCS connector (gs:// streaming checkpoints shared by executors)
#   - Structured Streaming Kafka source/sink
#   - PostgreSQL JDBC driver for the Iceberg JdbcCatalog
# Build context is the REPO ROOT (the job code is baked in at /opt/gdelt/src
# for Kubernetes; docker-compose additionally bind-mounts the repo at
# /workspace so local edits need no rebuild).
FROM apache/spark:3.5.5-python3

ARG ICEBERG_VERSION=1.10.2
ARG GCS_CONNECTOR_VERSION=hadoop3-2.2.22
ARG MAVEN=https://repo1.maven.org/maven2

USER root
RUN set -eux; \
    cd /opt/spark/jars; \
    curl -fsSLO "${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/iceberg/iceberg-gcp-bundle/${ICEBERG_VERSION}/iceberg-gcp-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSLO "${MAVEN}/com/google/cloud/bigdataoss/gcs-connector/${GCS_CONNECTOR_VERSION}/gcs-connector-${GCS_CONNECTOR_VERSION}-shaded.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"; \
    curl -fsSLO "${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"; \
    curl -fsSLO "${MAVEN}/org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar"

ENV PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}"

# Streaming checkpoints mount the named volume `spark-checkpoints` here
# (docker-compose) or a PVC (k3d). Docker initializes an EMPTY named volume
# from the image directory's contents and ownership — created here as the
# runtime user (spark, uid 185) so jobs can mkdir checkpoint subdirs
# (lesson from W5: a root-initialized volume → "mkdir of
# file:/opt/spark/checkpoints/country failed").
RUN mkdir -p /opt/spark/checkpoints /opt/gdelt/bin \
 && chown spark:spark /opt/spark/checkpoints

# Job code for Kubernetes (compose uses the /workspace bind mount instead).
COPY src /opt/gdelt/src
COPY docker/spark/submit.sh /opt/gdelt/bin/submit.sh
RUN chmod 0755 /opt/gdelt/bin/submit.sh

USER spark
WORKDIR /workspace
