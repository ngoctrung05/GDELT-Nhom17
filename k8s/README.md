# Kubernetes deployment

Step-by-step instructions: [`docs/guide/`](../docs/guide/README.md)
(k3d rehearsal: guide 2, Google Kubernetes Engine: guide 3, in English and
Vietnamese).

```
k8s/
├── config.example.env      copy to config.env (gitignored): target, project, passwords, Spark sizing
├── base/                   manifests shared by every target
│   ├── kafka.yaml          KRaft StatefulSet (broker+controller), Service kafka:29092
│   ├── lake-catalog.yaml   Postgres for the Iceberg JdbcCatalog
│   ├── clickhouse.yaml     serving (init SQL + users from ConfigMaps)
│   ├── grafana.yaml        provisioned dashboard
│   ├── ingest.yaml         ingest-follow (live tail, 0 replicas) + kafka-lag monitor
│   └── rbac-spark.yaml     service account for Spark drivers (create executor pods)
├── overlays/k3d/           1 broker, LocalStack S3, local-path PVCs, checkpoint PVC
├── overlays/gke/           3 brokers RF3/min-ISR2, pd-standard disks, 14-day retention
├── bin/                    deploy.sh, spark-job.sh, ingest-job.sh, pipeline.sh, reports.sh,
│                           exp-scaleout.sh, exp-fault.sh, ch.sh, status.sh, port-forward.sh …
├── k3d/                    up.sh / images.sh / down.sh
└── gke/                    00-setup-project, 10-create-cluster, 20-build-push, pause, resume, 99-teardown
```

Design notes

* **Spark** runs in client mode: each application is a Kubernetes Job whose
  pod is the driver (`docker/spark/submit.sh`); with `SPARK_EXECUTORS=N` it
  starts N executor pods owned by the driver pod, so killing the driver
  removes its executors and the Job's retry resumes from the checkpoint.
  The Spark image bakes `src/` in (rebuild/re-push after code changes).
* **Storage**: k3d uses LocalStack (S3FileIO, ephemeral) and a PVC for
  checkpoints; GKE uses Google Cloud Storage — Iceberg via GCSFileIO, the raw
  zone via the Google Cloud Storage client (`RAW_STORE=gcs`), checkpoints on
  `gs://` via the Hadoop GCS connector — so data survives pod and node loss.
* **GCP identity**: no keys of any kind (service-account keys and HMAC keys
  are blocked by default in organizations created since 2024). Spark pods
  (KSA `spark`, driver and executors) and ingestion pods (KSA `gdelt-ingest`)
  use **Workload Identity** → `gdelt-pipeline@…`; nodes run as
  `gdelt-nodes@…` (default node role + Artifact Registry reader).
* **Kafka clients** use `kafka:29092` exactly as in docker-compose, so the
  ClickHouse Kafka-engine DDL and every job default are unchanged.
* Secrets (`k8s/.secrets/`, `config.env`) are gitignored and excluded from
  image builds (`.dockerignore`).
