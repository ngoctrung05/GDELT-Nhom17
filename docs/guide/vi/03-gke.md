# 3. Chạy trên Google Cloud (GKE)

Đi từ một tài khoản Google trống đến cluster Kubernetes 4 node chạy toàn bộ
pipeline, các thí nghiệm, và dọn dẹp sạch sẽ khi xong. Mọi lệnh chạy trên
**laptop của bạn**; cluster vẫn chạy khi bạn tắt laptop.

**Trước khi bắt đầu:** làm xong hướng dẫn 2 (k3d). Mọi bước ở đây đã được chạy
thử ở đó, nên thời gian trả tiền dành cho dữ liệu và thí nghiệm, không phải để
sửa lỗi.

## 3.0 Tổng quan

| Hạng mục | Giá trị |
|---|---|
| Cluster | GKE Standard, zonal, 4 × `e2-standard-4` (16 vCPU, 64 GB; mỗi node dùng được ≈ 13 GiB). Gói dùng thử (giới hạn 8 vCPU): 4 × `e2-highmem-2` (8 vCPU, 64 GB). **Không** dùng `e2-standard-2`: GKE giữ lại ≈ 25% RAM mỗi node 8 GB nên các job Spark không xếp được |
| Lưu trữ | Google Cloud Storage: bucket raw zone (bật versioning) + bucket lake (Iceberg + checkpoint); persistent disk cho Kafka (3 × 30 GB), ClickHouse (20 GB), catalog (2 GB) |
| Kafka | 3 broker, replication factor 3, min ISR 2, giữ dữ liệu 14 ngày |
| Chi phí chạy 24/7 (us-central1) | `e2-standard-4`: ≈ 12,9 USD/ngày cho node + ≈ 0,4 USD/ngày cho disk/storage → **≈ 80 USD cho 6 ngày** (`e2-highmem-2`: ≈ 52 USD) |
| Credit miễn phí | 300 USD / 90 ngày; billing account dùng thử tối đa 8 vCPU cùng lúc, hết hạn không tự trừ tiền (account đã nâng cấp có quota vCPU cao hơn và sẽ bị trừ tiền khi hết credit) |

Thời gian tới khi có dashboard đầu tiên: khoảng 1 giờ setup, sau đó 2–3 giờ
backfill.

### Lịch gợi ý cho 6 ngày

| Ngày | Công việc | Lệnh (các mục bên dưới) |
|---|---|---|
| 0 (trước khi thuê) | Tài khoản, công cụ, cấu hình, chạy thử k3d xong | 3.1–3.3 |
| 1 | Setup project, cluster, image, deploy, **backfill 4 tuần**, xử lý batch, báo cáo đầu tiên | 3.4–3.8 |
| 2 | Demo replay giả lập live (một sự kiện nổi lên trên dashboard), đo latency | 3.9 |
| 3 | Thí nghiệm scale-out (1/2/4 executor), các biến thể throughput | 3.10 |
| 4 | Thí nghiệm fault injection (executor, driver, broker) | 3.11 |
| 5 | Nạp GDELT live 24 giờ (dashboard thời gian thực), báo cáo cuối | 3.12, hướng dẫn 4 |
| 6 | Xuất toàn bộ kết quả, dọn dẹp | 3.14 |

Tạm dừng node pool mỗi khi không ai làm việc trong vài giờ (3.13).

---

## 3.1 Tạo tài khoản và kích hoạt gói dùng thử

1. Vào <https://console.cloud.google.com> bằng tài khoản Google **chưa từng
   dùng Google Cloud** (mỗi thành viên nhóm có một gói dùng thử riêng).
2. Bấm **Start free / Activate** và điền form. Cần thẻ Visa/Mastercard để xác
   minh danh tính; gói dùng thử **không** trừ tiền thẻ, và sau khi hết hạn cũng
   không trừ tiền trừ khi bạn tự bấm *Upgrade*.
3. Bạn có 300 USD credit trong 90 ngày và một billing account tên *My Billing
   Account*.

Chỉ kích hoạt khi đã sẵn sàng dùng: 90 ngày bắt đầu tính từ lúc này.

## 3.2 Cài công cụ trên laptop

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

Cần thêm (đã dùng ở hướng dẫn 1–2): Docker, python3, git, curl.

```bash
gcloud version && kubectl version --client && docker version --format '{{.Server.Version}}'
```

## 3.3 Đăng nhập, tạo project, gắn billing

```bash
gcloud auth login                       # mở trình duyệt; chọn tài khoản của bạn

gcloud billing accounts list            # ghi lại ACCOUNT_ID, vd. 0X0X0X-0X0X0X-0X0X0X
PROJECT=gdelt-capstone-$RANDOM          # project id là duy nhất toàn cầu: thêm hậu tố
gcloud projects create "$PROJECT" --name="GDELT capstone"
gcloud billing projects link "$PROJECT" --billing-account=<ACCOUNT_ID>
gcloud config set project "$PROJECT"
echo "$PROJECT"                         # ghi lại
```

Kiểm tra quota của gói dùng thử ở region sẽ dùng (mặc định `us-central1`):

```bash
gcloud compute regions describe us-central1 --flatten=quotas \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" \
  | grep -E "^CPUS |IN_USE_ADDRESSES|DISKS_TOTAL_GB"
```

Cần `CPUS` ≥ 8, `IN_USE_ADDRESSES` ≥ 4 (mỗi node một địa chỉ), `DISKS_TOTAL_GB`
≥ 300. Nếu thiếu, dùng 3 node (`GKE_NODES=3`) hoặc xin tăng quota ở *IAM &
Admin → Quotas*.

> Chọn region: `us-central1` có giá e2 rẻ nhất. `asia-southeast1` (Singapore)
> gần Việt Nam hơn (`kubectl` phản hồi nhanh hơn) nhưng đắt hơn ≈ 20%. Máy chủ
> GDELT ở Mỹ nên chọn region nào cũng vậy.

## 3.4 Cấu hình repository

```bash
cp k8s/config.example.env k8s/config.env     # nếu chưa làm ở hướng dẫn 2
```

Sửa `k8s/config.env`:

```bash
TARGET=gke
IMAGE_TAG=v1
GCP_PROJECT=gdelt-capstone-12345     # project id của bạn
GCP_REGION=us-central1
GCP_ZONE=us-central1-a
BILLING_ACCOUNT=0X0X0X-0X0X0X-0X0X0X # để tạo cảnh báo ngân sách
LAKE_CATALOG_PASSWORD=<tự đặt>
CLICKHOUSE_PASSWORD=<tự đặt>
GRAFANA_ADMIN_PASSWORD=<tự đặt>
SPARK_EXECUTORS=2                    # mặc định cho các job batch trên GKE
GKE_MACHINE=e2-standard-4            # free trial (8 vCPU cap): e2-highmem-2
SPARK_EXECUTOR_CORES=2
SPARK_EXECUTOR_REQUEST_CORES=1500m
SPARK_EXECUTOR_MEMORY=3g
SPARK_EXECUTOR_MEMORY_OVERHEAD=2g   # off-heap (RocksDB state, bounded to 1 GB)
```

`k8s/config.env` và `k8s/.secrets/` đã nằm trong `.gitignore`. Tuyệt đối không
commit hay dán chúng vào chat; nếu cần thì gửi riêng cho thành viên nhóm.

## 3.5 Tạo tài nguyên cloud (≈ 3 phút)

```bash
k8s/gke/00-setup-project.sh
```

Script tạo:

| Tài nguyên | Tên | Mục đích |
|---|---|---|
| API | container, artifactregistry, storage, iam, billingbudgets | các dịch vụ cần dùng |
| Bucket | `gs://<project>-gdelt-raw` (bật versioning) | raw zone bất biến |
| Bucket | `gs://<project>-gdelt-lake` | kho Iceberg + checkpoint streaming |
| Service account | `gdelt-pipeline@…` chỉ có quyền trên hai bucket | danh tính của các pod Spark và pod nạp dữ liệu (Workload Identity, không có key) |
| Service account | `gdelt-nodes@…` (`container.defaultNodeServiceAccount`, đọc registry) | danh tính của các node trong cluster |
| Registry | Artifact Registry `gdelt` | container image |
| Budget | `gdelt-capstone`, gửi email ở mức ≈ 50/100/200/300 USD chi phí gộp | chặn rủi ro chi phí |

> **Không tạo bất kỳ loại key nào.** Các organization tạo từ 2024 mặc định
> cấm tạo key cho service account, kể cả HMAC key
> (`constraints/iam.disableServiceAccountKeyCreation`), và không cấp role nào
> cho service account mặc định của Compute Engine. Vì vậy mọi pod lấy quyền
> truy cập GCS qua **Workload Identity**: service account Kubernetes `spark`
> (driver + executor Spark) và `gdelt-ingest` (producer, replay, inventory)
> đóng vai `gdelt-pipeline` (do `10-create-cluster.sh` gắn); raw zone được
> ghi bằng thư viện Google Cloud Storage (`RAW_STORE=gcs`). Các node chạy
> bằng `gdelt-nodes`. Cách này chạy được dù project có thuộc
> organization hay không, với role *Admin* hoặc *Owner* trên project.
>
> Budget: nếu billing account là của người khác, để trống `BILLING_ACCOUNT`
> (script sẽ bỏ qua budget) và nhờ chủ billing tạo ở *Billing → Budgets &
> alerts*. Bạn vẫn tự kiểm tra được billing đã gắn chưa:
> `gcloud billing projects describe <project>`.

## 3.6 Tạo cluster (≈ 6–8 phút)

```bash
k8s/gke/10-create-cluster.sh
kubectl get nodes                  # 4 node Ready
```

Bắt đầu tính tiền từ đây (≈ 0,54 USD/giờ với `e2-standard-4`). Ổ boot là 30 GB `pd-standard` (ổ
mặc định 100 GB balanced sẽ đắt gấp ~4 lần).

## 3.7 Build và đẩy image (≈ 10–15 phút, tải lên ≈ 1 GB)

```bash
k8s/gke/20-build-push.sh
```

Sau mỗi lần sửa code trong `src/`: tăng `IMAGE_TAG` trong `config.env`, chạy
lại script này, rồi `k8s/bin/deploy.sh`.

## 3.8 Deploy, backfill lịch sử và xử lý (ngày 1)

### Deploy

```bash
k8s/bin/deploy.sh                  # ≈ 5 phút lần đầu
k8s/bin/status.sh
```

Kết quả mong đợi: `kafka-0..2`, `lake-catalog-0`, `clickhouse-0`, `grafana-…`,
`kafka-lag-…` đều Running.

### Backfill (≈ 2–3 giờ cho 4 tuần)

Tải 4 tuần tháng 1/2024 (≈ 14 GB nén, ≈ 40 GB giải nén — vượt xa mốc 20 GB)
vào raw zone và Kafka. Chỉ **một** job, để bản ghi đến theo đúng thứ tự thời
gian:

```bash
k8s/bin/ingest-job.sh -d -n backfill --start-date 2024-01-01 --end-date 2024-01-28 --skip-existing
kubectl -n gdelt logs -f job/backfill          # Ctrl-C chỉ dừng xem log, không dừng job
```

Nếu job lỗi hoặc bạn dừng nó, chạy **đúng** lệnh đó với tên mới (`-n
backfill2`); `--skip-existing` sẽ tiếp tục từ chỗ đã dừng.

Xem tiến độ bất cứ lúc nào:

```bash
gcloud storage du -s gs://<project>-gdelt-raw      # dung lượng đã lưu
k8s/bin/status.sh                                   # số message trong Kafka
```

### Xử lý batch (≈ 20–40 phút)

Khi job backfill có `COMPLETIONS 1/1`:

```bash
k8s/bin/pipeline.sh batch
```

Lần lượt chạy: Events Silver, GKG Silver, Gold (4 loại tổng hợp × 3 kích thước
cửa sổ), chấm điểm burst cho mọi cửa sổ. Mỗi bước in log ra; bước cuối in các
bảng *rising topics*.

### Báo cáo và dashboard đầu tiên

```bash
k8s/bin/reports.sh                  # -> docs/cluster/*.md (≈ 15 phút)
k8s/bin/port-forward.sh             # Grafana http://localhost:3000
```

Trong Grafana, chọn khoảng thời gian 2024-01-01 → 2024-01-29. Hướng dẫn 4 giải
thích cần xem gì.

## 3.9 Demo replay giả lập live + đo latency (ngày 2)

Mục tiêu (deliverable của đề): *một sự kiện nổi lên được nhìn thấy trên
dashboard trong lúc replay*. Nạp các ngày **sau** phần backfill với tốc độ cố
định, trong khi các job streaming chạy liên tục:

```bash
k8s/bin/pipeline.sh live-start --no-follow     # Gold + bursts chạy liên tục (không nạp GDELT live)
k8s/bin/ingest-job.sh -d -n demo --start-date 2024-01-29 --end-date 2024-01-30 \
    --slot-seconds 20 --skip-existing          # 2 ngày tin tức trong ≈ 64 phút
k8s/bin/port-forward.sh
```

Trong Grafana: khoảng thời gian 2024-01-28 → 2024-01-31, refresh 30 giây,
granularity `15m`. Theo dõi bảng *Rising topics* và panel *Bursts per window*
thay đổi khi từng slot đến; hàng dưới cùng hiện latency đầu-cuối, số dòng/giây
của Spark và lag theo giờ thật. Chụp màn hình để đưa vào báo cáo.

Khi job demo chạy xong:

```bash
k8s/bin/pipeline.sh live-stop
k8s/bin/reports.sh analytics        # analytics_report.md có bảng latency
```

> Không replay lại các ngày đã có trong pipeline vào các job chuẩn, và không
> bao giờ chạy GDELT live (`live-start` không có `--no-follow`) trước khi
> replay dữ liệu 2024: dữ liệu live năm 2026 đẩy watermark event time vượt quá
> 2024, và mọi bản ghi replay sau đó sẽ bị loại vì đến muộn.

## 3.10 Thí nghiệm scale-out và throughput (ngày 3)

Dừng các job live trước (`k8s/bin/pipeline.sh live-stop`): 4 executor cần
toàn bộ cluster.

```bash
k8s/bin/exp-scaleout.sh             # cùng một backlog với 1, 2, 4 executor (≈ 1–2 giờ)
```

Với backlog đủ 8 tuần, riêng query topic đã mất vài giờ mỗi lần chạy; lần đo
thật dùng ba tổng hợp Events (≈ 68 / 38 / 27 phút cho 1 / 2 / 4 executor), chạy
không cần người trông và tự pause cluster khi xong — máy laptop phải luôn thức,
vì script điều phối các lần chạy từ máy:

```bash
nohup bash -c 'ONLY=country,category,geo k8s/bin/exp-scaleout.sh; k8s/gke/pause.sh' > ~/scaleout.log 2>&1 &
```

Kết quả: `docs/cluster/experiments/scaleout-<thời gian>/results.md` — thời gian
tổng, thời gian xử lý, speedup và events/giây theo số executor. Các lần chạy
dùng bảng có hậu tố (`_scale1`, …), checkpoint mới và topic changelog demo, nên
bảng chuẩn và dashboard không bị ảnh hưởng.

Các biến thể (mỗi lần cho thêm một file kết quả):

```bash
# throughput theo kích thước micro-batch (cố định 2 executor)
for cap in 100000 500000 2000000; do
  EXECUTORS_LIST="2" MAX_PER_TRIGGER=$cap k8s/bin/exp-scaleout.sh
done
# tải nhẹ hơn: chỉ các tổng hợp của Events
ONLY=country,category k8s/bin/exp-scaleout.sh
```

Xem trực tiếp khi đang chạy: `kubectl -n gdelt get pods -w` (pod executor xuất
hiện rồi biến mất), panel Grafana *Spark processing rate*.

## 3.11 Thí nghiệm fault injection (ngày 4)

```bash
KILL_BROKER=1 k8s/bin/exp-fault.sh
```

Trong một lần chạy Gold (2 executor, micro-batch nhỏ), script lần lượt kill
một pod executor, rồi pod driver, rồi broker Kafka `kafka-1`; Job khởi động lại
driver, driver chạy tiếp từ checkpoint trên GCS. Cuối cùng script đối chiếu bảng
kết quả với Silver. Báo cáo: `docs/cluster/experiments/fault-<thời gian>/report.md`
(timeline, thời gian phục hồi, batch id được xử lý lại, kết quả đối chiếu). Nên
chạy 2–3 lần để báo cáo một khoảng giá trị.

Các biến thể làm tay:

```bash
kubectl -n gdelt delete pod clickhouse-0      # sự cố lớp serving: hàng đợi Kafka tự chạy tiếp
kubectl -n gdelt delete pod kafka-2           # mất broker trong lúc đang nạp dữ liệu
gcloud compute instances list                 # rồi xoá một VM node (nó sẽ được tạo lại)
```

## 3.12 Nạp dữ liệu live thật (ngày 5)

```bash
k8s/bin/pipeline.sh live-start      # Gold + bursts + nạp GDELT live (mỗi 15 phút)
```

Grafana: khoảng thời gian *Last 24 hours*, granularity `15m`/`1h`. Dữ liệu live
là của hôm nay, nên baseline cho burst sẽ tích luỹ dần trong các giờ sau. Dừng
bằng `k8s/bin/pipeline.sh live-stop`, rồi chạy `k8s/bin/reports.sh` lần cuối.

## 3.13 Vận hành hằng ngày

```bash
k8s/bin/status.sh                     # tình trạng hệ thống
kubectl -n gdelt get jobs             # job nào đã/đang chạy
kubectl -n gdelt logs -f job/<tên>    # theo dõi một job
k8s/gke/pause.sh                      # node -> 0 (không tốn tiền VM, giữ dữ liệu)
k8s/gke/resume.sh                     # bật lại node, các dịch vụ gắn lại disk
```

Xem chi phí: Console → *Billing → Reports* (lọc theo project). Email budget
theo dõi chi phí gộp ngay cả khi credit đang trả thay.

Cấp quyền cho thành viên nhóm: Console → *IAM* → *Grant access* → email của họ
với role *Kubernetes Engine Developer* (+ *Storage Object Viewer*). Họ chạy
`gcloud container clusters get-credentials gdelt --zone us-central1-a
--project <project>` và cần một bản `k8s/config.env` (không cần secrets trừ
khi họ chạy `deploy.sh`).

## 3.14 Dọn dẹp (ngày cuối)

1. Xuất những gì cần giữ: `docs/cluster/` (báo cáo + thí nghiệm), ảnh chụp
   Grafana, và nếu muốn thì `gcloud storage cp -r gs://<project>-gdelt-lake/… .`
2. Xoá:
   ```bash
   k8s/gke/99-teardown.sh                # cluster + disk; giữ bucket và image
   k8s/gke/99-teardown.sh --purge-data   # … xoá luôn bucket và registry
   ```
3. Hôm sau: *Billing → Reports* phải gần 0 cho project. Muốn dừng hẳn:
   *IAM & Admin → Settings → Shut down* project.

## 3.15 Xử lý sự cố

| Hiện tượng | Nguyên nhân / cách xử lý |
|---|---|
| `Quota 'CPUS' exceeded` khi tạo cluster | Gói dùng thử giới hạn 8 vCPU: dùng `GKE_MACHINE=e2-highmem-2` (4 × 2 vCPU); xoá VM còn sót |
| Pod driver/executor Spark `Pending`: `Insufficient memory` | Node quá nhỏ (vd. `e2-standard-2`): sửa `GKE_MACHINE` trong `config.env`, xoá các Job đang chạy, chạy `k8s/gke/15-change-nodes.sh` (tạo node pool mới, xoá pool cũ; giữ nguyên ổ đĩa và dữ liệu) |
| Quota `IN_USE_ADDRESSES` | Dùng `GKE_NODES=3`, hoặc xin tăng quota |
| Pod `Pending`: `Insufficient cpu` | Quá nhiều executor Spark cùng lúc: dừng job live, giảm `-x`/`SPARK_EXECUTORS` |
| `ImagePullBackOff` | Chưa đẩy image cho `IMAGE_TAG` này: `k8s/gke/20-build-push.sh` |
| Log job: `403 … storage.objects.create` | Service account thiếu quyền trên bucket: chạy lại `00-setup-project.sh` |
| Log Spark: `Error getting access token from metadata server` / `403 … iam.serviceAccounts.getAccessToken` | Workload Identity chưa được gắn: chạy lại `10-create-cluster.sh` (binding) và `deploy.sh` (annotation); kiểm tra `kubectl -n gdelt get sa spark -o yaml` có `iam.gke.io/gcp-service-account` |
| `00-setup-project.sh`: `412 … disableServiceAccountKeyCreation` | Đang chạy bản script cũ (tạo key): cập nhật code mới nhất rồi chạy lại |
| `ImagePullBackOff` kèm `403 Forbidden` | Node không có quyền đọc registry: chạy lại `00-setup-project.sh` (cấp role reader cho `gdelt-nodes`) |
| Producer: `raw-zone bucket … not reachable` / `403` | Workload Identity của `gdelt-ingest` chưa được gắn: chạy lại `10-create-cluster.sh` và `deploy.sh`; `kubectl -n gdelt get sa gdelt-ingest -o yaml` phải có `iam.gke.io/gcp-service-account` |
| Pod Kafka khởi động lại liên tục | `kubectl -n gdelt logs kafka-0`; cả 3 phải cùng khởi động (Parallel policy) — kiểm tra PVC đã `Bound` |
| Grafana không có dữ liệu | Khoảng thời gian (2024 hay hiện tại); `k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg"`; nếu bằng 0: `k8s/bin/apply-clickhouse-schema.sh --reset` |
| Backfill chậm (> 3 giây/slot) | Bình thường ≈ 1,5–2,5 giây/slot; chạy đơn luồng có chủ đích (giữ thứ tự thời gian) |
| Quên tắt cluster | Chạy `k8s/gke/pause.sh` ngay; email budget sẽ cảnh báo ở mức ≈ 50 USD |
| Ổ Kafka > 70 % (`kubectl -n gdelt exec kafka-0 -- df -h /var/lib/kafka`) | 8 tuần dữ liệu ≈ 23 GB mỗi broker, chưa tính changelog Gold. Tăng dung lượng trực tiếp (không cần restart, StorageClass `standard`): `for i in 0 1 2; do kubectl -n gdelt patch pvc data-kafka-$i -p '{"spec":{"resources":{"requests":{"storage":"80Gi"}}}}'; done` — patch PVC, không sửa manifest (`volumeClaimTemplates` không đổi được) |
| Executor Gold bị `OOMKilled` | State RocksDB vượt bộ nhớ pod: giữ `SPARK_EXECUTOR_MEMORY_OVERHEAD=2g` (RocksDB bị giới hạn 1 GB); chạy lại `k8s/bin/pipeline.sh gold` — job tiếp tục từ checkpoint và chỉ chạy lại batch chưa commit |
| Job bị `ImagePullBackOff` ngay sau khi sửa `IMAGE_TAG` | Đổi tag trước khi build: build/đẩy image trước (`20-build-push.sh`), sau đó mới đổi `IMAGE_TAG`; pod đang kẹt sẽ tự tải image khi image đã có |
| `reports.sh` đứng 30+ phút ở "Refreshing Silver" | Events Silver đọc lại cả topic vì chưa có checkpoint: khi Silver đã đầy đủ, tạo checkpoint ở cuối topic: `k8s/bin/spark-job.sh -n silver-seed -e STREAM_STARTING_OFFSETS=latest silver/silver_job.py`; hoặc dùng `reports.sh --no-silver` |
