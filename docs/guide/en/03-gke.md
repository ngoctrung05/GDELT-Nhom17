# 3. Running on Google Cloud (GKE)

From an empty Google account to a 4-node Kubernetes cluster running the whole
pipeline, the experiments, and a clean teardown. Commands run on **your
laptop**; the cluster keeps running when the laptop is off.

**Before you start:** finish guide 2 (k3d). Every step here has already been
exercised there, so the paid time is spent on data and experiments, not on
debugging.

## 3.0 Overview

| What | Value |
|---|---|
| Cluster | GKE Standard, zonal, 4 × `e2-standard-4` (16 vCPU, 64 GB; ≈ 13 GiB allocatable per node). Free trial (8 vCPU cap): 4 × `e2-highmem-2` (8 vCPU, 64 GB). **Not** `e2-standard-2`: GKE keeps ≈ 25% of each 8 GB node and the Spark jobs do not fit |
| Storage | Google Cloud Storage: raw zone bucket (versioned) + lake bucket (Iceberg + checkpoints); persistent disks for Kafka (3 × 30 GB), ClickHouse (20 GB), catalog (2 GB) |
| Kafka | 3 brokers, replication factor 3, min ISR 2, 14-day retention |
| Cost, running 24/7 (us-central1) | `e2-standard-4`: ≈ 12.9 USD/day for nodes + ≈ 0.4 USD/day disks/storage → **≈ 80 USD for 6 days** (`e2-highmem-2`: ≈ 52 USD) |
| Free credit | 300 USD / 90 days, max 8 vCPU at once on a trial billing account, no automatic charge after the trial (an upgraded account has a higher vCPU quota and is charged once the credit is spent) |

Time to first dashboard: about 1 hour of setup, then 2–3 hours of backfill.

### Suggested 6-day plan

| Day | Work | Commands (sections below) |
|---|---|---|
| 0 (before) | Account, tools, config, k3d rehearsal done | 3.1–3.3 |
| 1 | Project setup, cluster, images, deploy, **backfill 4 weeks**, batch processing, first reports | 3.4–3.8 |
| 2 | Simulated-live replay demo (an emerging event appears on the dashboard), latency | 3.9 |
| 3 | Scale-out experiment (1/2/4 executors), throughput variations | 3.10 |
| 4 | Fault-injection experiment (executor, driver, broker) | 3.11 |
| 5 | Live GDELT ingestion 24 h (real-time dashboard), final reports | 3.12, guide 4 |
| 6 | Export everything, teardown | 3.14 |

Pause the node pool whenever nobody works for several hours (3.13).

---

## 3.1 Create the account and activate the free trial

1. Go to <https://console.cloud.google.com> with a Google account that has
   **never used Google Cloud** (each team member has their own trial).
2. Click **Start free / Activate** and fill in the form. A Visa/Mastercard is
   required for identity verification; the trial does **not** charge it, and
   nothing is charged after the trial unless you click *Upgrade* yourself.
3. You now have 300 USD credit for 90 days and a billing account named
   *My Billing Account*.

Activate only when you are ready to use it: the 90 days start now.

## 3.2 Install the tools on the laptop

Ubuntu/Debian:

```bash
sudo apt-get install -y apt-transport-https ca-certificates gnupg curl
curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
  | sudo gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg
echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \
  | sudo tee /etc/apt/sources.list.d/google-cloud-sdk.list
sudo apt-get update
sudo apt-get install -y google-cloud-cli google-cloud-cli-gke-gcloud-auth-plugin kubectl
```

macOS: `brew install --cask google-cloud-sdk && gcloud components install gke-gcloud-auth-plugin kubectl`.

Also needed (already used in guides 1–2): Docker, python3, git, curl.

```bash
gcloud version && kubectl version --client && docker version --format '{{.Server.Version}}'
```

## 3.3 Log in, create the project, link billing

```bash
gcloud auth login                       # opens the browser; choose your account

gcloud billing accounts list            # note ACCOUNT_ID, e.g. 0X0X0X-0X0X0X-0X0X0X
PROJECT=gdelt-capstone-$RANDOM          # project ids are global: add a suffix
gcloud projects create "$PROJECT" --name="GDELT capstone"
gcloud billing projects link "$PROJECT" --billing-account=<ACCOUNT_ID>
gcloud config set project "$PROJECT"
echo "$PROJECT"                         # write it down
```

Check the free-trial quotas of the region you will use (default
`us-central1`):

```bash
gcloud compute regions describe us-central1 --flatten=quotas \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" \
  | grep -E "^CPUS |IN_USE_ADDRESSES|DISKS_TOTAL_GB"
```

You need `CPUS` ≥ 8, `IN_USE_ADDRESSES` ≥ 4 (one per node), `DISKS_TOTAL_GB`
≥ 300. If one is lower, use 3 nodes (`GKE_NODES=3`) or request an increase in
*IAM & Admin → Quotas*.

> Region choice: `us-central1` has the lowest e2 prices. `asia-southeast1`
> (Singapore) is closer to Vietnam (snappier `kubectl`) but ≈ 20% more
> expensive. GDELT's servers are in the US either way.

## 3.4 Configure the repository

```bash
cp k8s/config.example.env k8s/config.env     # if not done in guide 2
```

Edit `k8s/config.env`:

```bash
TARGET=gke
IMAGE_TAG=v1
GCP_PROJECT=gdelt-capstone-12345     # your project id
GCP_REGION=us-central1
GCP_ZONE=us-central1-a
BILLING_ACCOUNT=0X0X0X-0X0X0X-0X0X0X # enables the budget alert
LAKE_CATALOG_PASSWORD=<choose>
CLICKHOUSE_PASSWORD=<choose>
GRAFANA_ADMIN_PASSWORD=<choose>
SPARK_EXECUTORS=2                    # default for batch jobs on GKE
GKE_MACHINE=e2-standard-4            # free trial (8 vCPU cap): e2-highmem-2
SPARK_EXECUTOR_CORES=2
SPARK_EXECUTOR_REQUEST_CORES=1500m
SPARK_EXECUTOR_MEMORY=3g
SPARK_EXECUTOR_MEMORY_OVERHEAD=2g   # off-heap (RocksDB state, bounded to 1 GB)
```

`k8s/config.env` and `k8s/.secrets/` are gitignored. Never commit or paste
them in chat; share them with teammates privately if needed.

## 3.5 Create the cloud resources (≈ 3 min)

```bash
k8s/gke/00-setup-project.sh
```

It creates:

| Resource | Name | Why |
|---|---|---|
| APIs | container, artifactregistry, storage, iam, billingbudgets | required services |
| Bucket | `gs://<project>-gdelt-raw` (versioned) | immutable raw zone |
| Bucket | `gs://<project>-gdelt-lake` | Iceberg warehouse + streaming checkpoints |
| Service account | `gdelt-pipeline@…` with access to the two buckets only | identity of the Spark and ingestion pods (Workload Identity, no keys) |
| Service account | `gdelt-nodes@…` (`container.defaultNodeServiceAccount`, reads the registry) | identity of the cluster nodes |
| Registry | Artifact Registry `gdelt` | container images |
| Budget | `gdelt-capstone`, e-mails at ≈ 50/100/200/300 USD of gross spend | cost guard |

> **No keys of any kind are created.** Organizations created since 2024
> forbid service-account keys *and* HMAC keys by default
> (`constraints/iam.disableServiceAccountKeyCreation`) and give the default
> compute service account no roles. Every pod therefore gets its GCS
> credentials through **Workload Identity**: the Kubernetes service accounts
> `spark` (Spark driver + executors) and `gdelt-ingest` (producer, replay,
> inventory) act as `gdelt-pipeline` (bound by `10-create-cluster.sh`); the
> raw zone is written with the Google Cloud Storage client (`RAW_STORE=gcs`).
> The nodes run as `gdelt-nodes`. This works with or without an
> organization, and with the project *Admin* or *Owner* role.
>
> Budget: when the billing account belongs to someone else, leave
> `BILLING_ACCOUNT` empty (the script skips the budget) and ask the billing
> owner to create it under *Billing → Budgets & alerts*. You can still check
> that billing is linked: `gcloud billing projects describe <project>`.

## 3.6 Create the cluster (≈ 6–8 min)

```bash
k8s/gke/10-create-cluster.sh
kubectl get nodes                  # 4 nodes Ready
```

Billing starts here (≈ 0.54 USD/hour with `e2-standard-4`). Boot disks are 30 GB `pd-standard`
(the default 100 GB balanced disks would cost ~4× more).

## 3.7 Build and push the images (≈ 10–15 min, upload ≈ 1 GB)

```bash
k8s/gke/20-build-push.sh
```

After any change under `src/`: bump `IMAGE_TAG` in `config.env`, re-run this
script, then `k8s/bin/deploy.sh`.

## 3.8 Deploy, backfill history and process it (day 1)

### Deploy

```bash
k8s/bin/deploy.sh                  # ≈ 5 min the first time
k8s/bin/status.sh
```

Expect `kafka-0..2`, `lake-catalog-0`, `clickhouse-0`, `grafana-…`,
`kafka-lag-…` Running.

### Backfill (≈ 2–3 hours for 4 weeks)

Download 4 weeks of January 2024 (≈ 14 GB zipped, ≈ 40 GB unzipped — well
above the 20 GB target) into the raw zone and Kafka. **One** job, so the
records arrive in time order:

```bash
k8s/bin/ingest-job.sh -d -n backfill --start-date 2024-01-01 --end-date 2024-01-28 --skip-existing
kubectl -n gdelt logs -f job/backfill          # Ctrl-C stops watching, not the job
```

If the job fails or you stop it, run the **same** command with a new name
(`-n backfill2`); `--skip-existing` continues where it stopped.

Progress at any time:

```bash
gcloud storage du -s gs://<project>-gdelt-raw      # bytes archived so far
k8s/bin/status.sh                                   # Kafka message counts
```

### Batch processing (≈ 20–40 min)

When the backfill job has `COMPLETIONS 1/1`:

```bash
k8s/bin/pipeline.sh batch
```

This runs, one after another: Events Silver, GKG Silver, Gold (4 aggregates ×
3 window sizes), burst scoring of every window. Each prints its log; the last
one prints the *rising topics* tables.

### First reports and dashboard

```bash
k8s/bin/reports.sh                  # -> docs/cluster/*.md (≈ 15 min)
k8s/bin/port-forward.sh             # Grafana http://localhost:3000
```

In Grafana set the time range to 2024-01-01 → 2024-01-29. Guide 4 explains
what to look at.

## 3.9 Simulated-live replay demo + latency (day 2)

Goal (brief deliverable): *an emerging event becomes visible on the dashboard
during replay*. Ingest the days **after** the backfill at a fixed pace while
the streaming jobs run continuously:

```bash
k8s/bin/pipeline.sh live-start --no-follow     # continuous Gold + bursts (no live GDELT)
k8s/bin/ingest-job.sh -d -n demo --start-date 2024-01-29 --end-date 2024-01-30 \
    --slot-seconds 20 --skip-existing          # 2 days of news in ≈ 64 min
k8s/bin/port-forward.sh
```

In Grafana: time range 2024-01-28 → 2024-01-31, refresh 30 s, granularity
`15m`. Watch the *Rising topics* table and *Bursts per window* panel change
while slots arrive; the bottom row shows end-to-end latency, Spark rows/s and
lag in wall-clock time. Take screenshots for the report.

When the demo job finishes:

```bash
k8s/bin/pipeline.sh live-stop
k8s/bin/reports.sh analytics        # analytics_report.md with the latency table
```

> Do not replay dates that are already in the pipeline into the canonical
> jobs, and never run live GDELT (`live-start` without `--no-follow`) before a
> 2024 replay: live 2026 data pushes the event-time watermark past 2024, and
> every replayed record would be dropped as late.

## 3.10 Scale-out and throughput experiments (day 3)

Stop the live jobs first (`k8s/bin/pipeline.sh live-stop`): 4 executors need
the whole cluster.

```bash
k8s/bin/exp-scaleout.sh             # same backlog with 1, 2, 4 executors (≈ 1–2 h)
```

With the full 8-week backlog the topic query alone takes hours per run; the
measured run used the three Events aggregates (≈ 68 / 38 / 27 min for 1 / 2 /
4 executors) and ran unattended, pausing the cluster at the end — keep the
laptop awake, the script orchestrates the runs from it:

```bash
nohup bash -c 'ONLY=country,category,geo k8s/bin/exp-scaleout.sh; k8s/gke/pause.sh' > ~/scaleout.log 2>&1 &
```

Result: `docs/cluster/experiments/scaleout-<time>/results.md` — wall time,
processing time, speedup and events/s per executor count. The runs use
suffixed tables (`_scale1`, …), fresh checkpoints and the demo changelog
topic, so canonical tables and the dashboard are not touched.

Variations (each is one more results file):

```bash
# throughput vs micro-batch size (fixed 2 executors)
for cap in 100000 500000 2000000; do
  EXECUTORS_LIST="2" MAX_PER_TRIGGER=$cap k8s/bin/exp-scaleout.sh
done
# a lighter workload: Events aggregates only
ONLY=country,category k8s/bin/exp-scaleout.sh
```

Watch a run live: `kubectl -n gdelt get pods -w` (executor pods appear and
disappear), Grafana panel *Spark processing rate*.

## 3.11 Fault-injection experiment (day 4)

```bash
KILL_BROKER=1 k8s/bin/exp-fault.sh
```

During one Gold run (2 executors, small micro-batches) the script kills an
executor pod, then the driver pod, then Kafka broker `kafka-1`; the Job
restarts the driver, which resumes from its checkpoint on GCS. Finally it
reconciles the result tables against Silver. Report:
`docs/cluster/experiments/fault-<time>/report.md` (timeline, recovery time,
re-processed batch ids, reconciliation). Run it 2–3 times to report a range.

Manual variations:

```bash
kubectl -n gdelt delete pod clickhouse-0      # serving outage: Kafka queue resumes
kubectl -n gdelt delete pod kafka-2           # broker loss while ingest runs
gcloud compute instances list                 # then delete one node VM (it is recreated)
```

## 3.12 Real live ingestion (day 5)

```bash
k8s/bin/pipeline.sh live-start      # Gold + bursts + live GDELT tail (every 15 min)
```

Grafana time range *Last 24 hours*, granularity `15m`/`1h`. The live data is
from today, so baselines for bursts build up over the following hours. Stop
with `k8s/bin/pipeline.sh live-stop`, then the final `k8s/bin/reports.sh`.

## 3.13 Daily operations

```bash
k8s/bin/status.sh                     # health
kubectl -n gdelt get jobs             # what ran / runs
kubectl -n gdelt logs -f job/<name>   # follow a job
k8s/gke/pause.sh                      # nodes -> 0 (no VM cost, data kept)
k8s/gke/resume.sh                     # nodes back, services reattached
```

Check spending: Console → *Billing → Reports* (filter the project). The
budget e-mails track gross cost even while the credit pays it.

Give teammates access: Console → *IAM* → *Grant access* → their e-mail with
role *Kubernetes Engine Developer* (+ *Storage Object Viewer*). They run
`gcloud container clusters get-credentials gdelt --zone us-central1-a
--project <project>` and need a copy of `k8s/config.env` (not of the secrets
unless they run `deploy.sh`).

## 3.14 Teardown (last day)

1. Export what you need: `docs/cluster/` (reports + experiments), Grafana
   screenshots, optionally `gcloud storage cp -r gs://<project>-gdelt-lake/… .`
2. Delete:
   ```bash
   k8s/gke/99-teardown.sh                # cluster + disks; keeps buckets & images
   k8s/gke/99-teardown.sh --purge-data   # … and the buckets and the registry
   ```
3. Next day: *Billing → Reports* should show ≈ 0 for the project. To stop
   everything for good: *IAM & Admin → Settings → Shut down* the project.

## 3.15 Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `Quota 'CPUS' exceeded` creating the cluster | Free trial cap is 8 vCPU: use `GKE_MACHINE=e2-highmem-2` (4 × 2 vCPU); delete leftover VMs |
| Spark driver/executor `Pending`: `Insufficient memory` | Nodes too small (e.g. `e2-standard-2`): set `GKE_MACHINE` in `config.env`, delete active Jobs, run `k8s/gke/15-change-nodes.sh` (new node pool, old one deleted; disks and data kept) |
| `IN_USE_ADDRESSES` quota | Use `GKE_NODES=3`, or request a quota increase |
| Pod `Pending`: `Insufficient cpu` | Too many Spark executors at once: stop live jobs, lower `-x`/`SPARK_EXECUTORS` |
| `ImagePullBackOff` | Images not pushed for this `IMAGE_TAG`: `k8s/gke/20-build-push.sh` |
| Job log: `403 … storage.objects.create` | Service account lacks bucket access: re-run `00-setup-project.sh` |
| Spark log: `Error getting access token from metadata server` / `403 … iam.serviceAccounts.getAccessToken` | Workload Identity not wired: re-run `10-create-cluster.sh` (binding) and `deploy.sh` (annotation); check `kubectl -n gdelt get sa spark -o yaml` shows `iam.gke.io/gcp-service-account` |
| `00-setup-project.sh`: `412 … disableServiceAccountKeyCreation` | An old version of the script tried to create a key: pull the latest code and re-run |
| `ImagePullBackOff` with `403 Forbidden` | Nodes lack registry access: re-run `00-setup-project.sh` (grants `gdelt-nodes` the reader role) |
| Producer: `raw-zone bucket … not reachable` / `403` | Workload Identity of `gdelt-ingest` not wired: re-run `10-create-cluster.sh` and `deploy.sh`; `kubectl -n gdelt get sa gdelt-ingest -o yaml` must show `iam.gke.io/gcp-service-account` |
| Kafka pods restart in a loop | `kubectl -n gdelt logs kafka-0`; all 3 must start together (Parallel policy) — check PVCs are `Bound` |
| Grafana shows no data | Time range (2024 vs now); `k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg"`; if 0: `k8s/bin/apply-clickhouse-schema.sh --reset` |
| Backfill slow (> 3 s/slot) | Normal ≈ 1.5–2.5 s/slot; it is single-threaded by design (time order) |
| Forgot to stop the cluster | `k8s/gke/pause.sh` now; the budget mail warns you at ≈ 50 USD |
| Kafka disk > 70 % (`kubectl -n gdelt exec kafka-0 -- df -h /var/lib/kafka`) | 8 weeks of data ≈ 23 GB per broker before the Gold changelog. Grow the volumes online (no restart, StorageClass `standard`): `for i in 0 1 2; do kubectl -n gdelt patch pvc data-kafka-$i -p '{"spec":{"resources":{"requests":{"storage":"80Gi"}}}}'; done` — patch the PVCs, not the manifest (`volumeClaimTemplates` are immutable) |
| Gold executors `OOMKilled` | RocksDB state outgrew the pod: keep `SPARK_EXECUTOR_MEMORY_OVERHEAD=2g` (RocksDB is bounded to 1 GB); re-run `k8s/bin/pipeline.sh gold` — it resumes from the checkpoint and re-runs only the uncommitted batch |
| A Job `ImagePullBackOff` right after editing `IMAGE_TAG` | The new tag was set before it was built: build/push first (`20-build-push.sh`), only then change `IMAGE_TAG`; the stuck pod pulls the image by itself once it exists |
| `reports.sh` spends 30+ min in "Refreshing Silver" | Events Silver re-reads the topic without a checkpoint: once Silver is complete, seed its checkpoint at the end of the topic: `k8s/bin/spark-job.sh -n silver-seed -e STREAM_STARTING_OFFSETS=latest silver/silver_job.py`; or use `reports.sh --no-silver` |
