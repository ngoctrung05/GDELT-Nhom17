# Phân tích luồng sự kiện tin tức toàn cầu với GDELT

[English](README.md) | **Tiếng Việt**

Pipeline dữ liệu lớn dạng streaming trên các nguồn tin GDELT 2.0: nạp **Events +
GKG** của GDELT 2.0 (backfill, theo dõi live, replay có nhịp) vào raw zone bất
biến và Kafka; các bảng Iceberg **Silver** đã kiểm định; Spark Structured
Streaming tính các cửa sổ theo event time ở tầng **Gold** (15 phút / 1 giờ / 24
giờ) cho số sự kiện theo quốc gia, loại CAMEO, lưới địa lý và theme/nhân vật/tổ
chức của GKG; **phát hiện bùng nổ** so với baseline lịch sử, kèm chức năng bắt
buộc *chủ đề đang lên*; phục vụ truy vấn bằng ClickHouse; đo độ trễ đầu-cuối và
thông lượng; và dashboard **Grafana** được provision sẵn. Chạy được trên Docker
Compose (laptop) và trên **Kubernetes** — k3d ở máy và **Google Kubernetes
Engine**, nơi toàn bộ dữ liệu đã được xử lý (`k8s/`).

**Tự chạy:** [`docs/guide/`](docs/guide/README.md) — hướng dẫn tiếng Anh và tiếng
Việt, từ cài đặt local đến thuê GKE, lịch chạy, các thí nghiệm, và cách đọc dữ
liệu, báo cáo.

## Kết quả trên GKE (tháng 12/2026)

Cluster: GKE, 4 × e2-standard-4; Kafka 3 broker (KRaft, RF 3, min ISR 2); raw
zone, Iceberg warehouse và checkpoint Spark nằm trên Google Cloud Storage; xác
thực hoàn toàn bằng Workload Identity (không dùng key service account).

| | |
|---|---|
| Dữ liệu | 8 tuần GDELT 2.0, 2024-01-01 → 2024-02-25: 5.376 slot mỗi nguồn, raw zone **32,27 GB** (GKG 31,8 GB) |
| Silver | **7.140.847** sự kiện (0 khóa trùng, 302 dòng bị gắn cờ, còn lại hợp lệ) · **7.855.564** bài báo GKG |
| Gold | Cửa sổ 15m / 1h / 24h theo quốc gia, loại sự kiện, ô địa lý và topic (186 triệu lượt gán theme, 25,8 triệu person, 18,7 triệu organization) |
| Bùng nổ | Chấm điểm 8,85 tr / 5,34 tr / 2,55 tr cặp (đối tượng, cửa sổ) → 630.839 / 343.116 / 80.477 bùng nổ (15m / 1h / 24h) |
| Tính đúng đắn | Đối soát Gold ↔ Silver **khớp tuyệt đối** ở mọi độ chi tiết (events, topic, geo); điểm bùng nổ được tính lại độc lập bằng Python: OK |
| Sau replay + live (12/12) | raw zone **35,13 GB**; **7.815.135** sự kiện và **8.543.365** bài báo; Gold ↔ Silver vẫn **khớp tuyệt đối** sau replay, hai lần executor hết bộ nhớ, lần xóa ClickHouse và lượt chạy live |
| Scale-out | Tổng hợp Events trên toàn bộ backlog: 1 → 2 → 4 executor = 68 → 38 → 27 phút, tăng tốc **1,8× / 2,56×** (1.742 → 4.460 sự kiện/giây) |
| Chịu lỗi | Giết executor, driver và broker Kafka (2 lần): batch đầu tiên commit sau khi giết driver **155–159 s**, chạy lại 1 batch, đối soát vẫn khớp tuyệt đối · Xóa pod ClickHouse: truy vấn lại được sau **28 s**, không mất dòng nào |
| Replay có nhịp (45×) | 192 slot mỗi nguồn, 644 nghìn bản ghi; độ trễ đầu-cuối p50 55–121 s, p95 70–204 s lúc ổn định (p95 tới 1.086 s nếu tính cả lượt chạy, gồm hai lần executor hết bộ nhớ) |
| GDELT live (2 giờ) | Kafka → ClickHouse p50 / p95: quốc gia 68 / 73 s, topic 78 / 108 s, bùng nổ 134 / 193 s (6–7 batch mỗi loại Gold, 36 với bùng nổ) |

Báo cáo (bản tiếng Việt):
[chất lượng dữ liệu](docs/cluster/data_quality_report.vi.md) ·
[kiểm định Gold](docs/cluster/gold_validation.vi.md) ·
[phân tích, bùng nổ, phục vụ truy vấn](docs/cluster/analytics_report.vi.md) ·
[scale-out](docs/cluster/experiments/scaleout-20261209-1551/results.vi.md) ·
[chịu lỗi](docs/cluster/experiments/fault-20261209-2349/report.vi.md) ·
[toàn bộ thí nghiệm](docs/experiment_scenarios.vi.md).

## Kiến trúc

```
GDELT ──producer/replay──► raw zone S3/GCS (ghi 1 lần) lake.silver.gdelt_events / gdelt_gkg
  Events + GKG   └────────► Kafka ──Spark──► Iceberg ──► (đã kiểm định, khử trùng)
                             │
                             └─Structured Streaming─► lake.gold.* ─changelog─► ClickHouse ─► Grafana
                               country/category/geo/topic        │              gold_*_agg
                               cửa sổ 15m/1h/24h                  └─bursts─────► burst_scores
                                                                   (baseline z)  rising_topics()
```

Tầng dữ liệu theo đề bài: **raw** (file GDELT gốc, bất biến) → **silver**
(Iceberg, đã chuẩn hóa kiểu, kiểm định, khử trùng) → **gold** (tổng hợp theo cửa
sổ, phục vụ ClickHouse/Grafana). Thời gian sự kiện là `dateadded` của GDELT 2.0
(slot 15 phút mà báo chí đưa tin), nên các cửa sổ đo *mức độ chú ý của báo chí*.

## Tài liệu

| Tài liệu | Nội dung |
|---|---|
| [`docs/guide/`](docs/guide/README.md) | **Hướng dẫn chạy (EN/VI)**: local, k3d, GKE, đọc kết quả |
| [`docs/cluster/`](docs/cluster/) | **Bằng chứng từ lần chạy GKE** (EN + `.vi.md`): chất lượng dữ liệu, kiểm định Gold, phân tích, thí nghiệm — `k8s/bin/reports.sh` |
| [`docs/architecture.vi.md`](docs/architecture.vi.md) | Kiến trúc, lựa chọn công nghệ, mô hình dữ liệu, ngữ nghĩa xử lý, dung lượng, triển khai |
| [`docs/project_brief.md`](docs/project_brief.md) | Yêu cầu đề bài và thang điểm |
| [`docs/data_quality_report.md`](docs/data_quality_report.md) | Chất lượng dữ liệu raw zone + Silver (bản Compose) — `scripts/run_dq_report.sh` |
| [`docs/streaming_report.md`](docs/streaming_report.md) | Đối soát Gold tuần 5, độ nhạy watermark, thông lượng (bản Compose) — `scripts/run_streaming_validation.sh` |
| [`docs/analytics_report.md`](docs/analytics_report.md) | Kiểm định topic/geo/burst tuần 6–7, chủ đề đang lên, phục vụ truy vấn, độ trễ (bản Compose) — `scripts/run_analytics_report.sh` |

## Thành phần

| Thành phần | File / thư mục | Vai trò |
|---|---|---|
| Docker Compose | `docker-compose.yml` | Kafka (KRaft, hai listener), LocalStack S3, Iceberg catalog (Postgres), Spark, ClickHouse |
| Kubernetes | `k8s/` (kustomize base + overlay `k3d`, `gke`; script trong `k8s/bin`, `k8s/gke`, `k8s/k3d`) | Cùng pipeline dưới dạng Job/StatefulSet: `deploy.sh`, `ingest-job.sh`, `pipeline.sh batch\|live-start\|live-stop`, `spark-job.sh`, `reports.sh`, `exp-scaleout.sh`, `exp-fault.sh`, `pause.sh`/`resume.sh` |
| GDELT producer | `src/ingestion/gdelt_producer.py` | Tải **Events** (61 cột) + **GKG** (27 cột, bản rút gọn cho Kafka) của GDELT 2.0 theo slot 15 phút, lưu vào raw zone rồi đẩy vào `gdelt-events-raw` / `gdelt-gkg-raw`; `--follow` (theo dõi live), `--max-rate` |
| Replay | `src/ingestion/replay.py` | Phát lại từ raw zone vào Kafka theo nhịp — giả lập live cho demo và thí nghiệm |
| Lưu raw | `src/storage/raw_archive.py` | Ghi một lần lên S3/GCS kèm sha256 + URL nguồn |
| Hợp đồng cột | `src/common/gdelt_columns.py` | Nguồn duy nhất định nghĩa 61 trường Events + 27 trường GKG, envelope, layout khóa raw |
| Hạ tầng dùng chung | `src/common/pipeline.py` | Cấu hình Spark/lake, parser envelope, suy ra event time |
| Silver | `src/silver/silver_job.py`, `src/silver/gkg_silver_job.py` | Kafka → bảng Iceberg đã định kiểu, kiểm định, khử trùng (`MERGE INTO`), có checkpoint |
| Quy tắc kiểm định | `src/silver/validators.py` | Allow-list ISO/FIPS, mã gốc CAMEO, schema envelope |
| Báo cáo chất lượng | `src/silver/dq_report.py`, `src/storage/raw_inventory.py`, `src/silver/report_merge.py` | Truy vấn kiểm định → báo cáo chất lượng dữ liệu |
| Gold streaming | `src/streaming/window_aggregations.py` | Kafka → cửa sổ event time 15m/1h/24h (quốc gia, loại CAMEO, ô địa lý 1°, theme/person/org GKG) → Iceberg Gold + changelog Kafka; state RocksDB |
| Phát hiện bùng nổ | `src/analytics/burst_detection.py` | z-score của tỷ trọng so với 24 giờ / 7 ngày / 28 ngày cửa sổ trước → `lake.gold.gdelt_burst_scores`; `--follow` chấm lại khi chạy live; `--top N` trả lời *chủ đề nào tăng mạnh nhất* |
| Metrics | `src/common/metrics.py`, `src/monitoring/kafka_lag.py` | Tiến độ Spark (dòng/s, lag, state) + offset Kafka → ClickHouse |
| Phục vụ truy vấn | `docker/clickhouse/init/*.sql` | Kafka engine → bảng ReplacingMergeTree; view `rising_topics(granularity, n)`, `geo_concentration`, `pipeline_latency` |
| Dashboard | `docker/grafana/` | Grafana 11.3 + plugin ClickHouse, provision sẵn (`build_dashboard.py` sinh JSON) |
| Kiểm định | `src/streaming/validate_gold.py`, `src/analytics/validate_w6.py`, `report_w6.py` | Đối soát Gold↔Silver, tính lại điểm bùng nổ, kiểm tra tầng phục vụ, độ trễ |
| Dịch báo cáo | `src/common/report_vi.py` | Sinh bản tiếng Việt (`<tên>.vi.md`) cho các báo cáo |
| Flink SQL (khung) | `src/streaming/gdelt_aggregations.sql` | Ví dụ source/sink và truy vấn tổng hợp bằng Flink SQL (mục tiêu so sánh) |

## Bắt đầu nhanh — Kubernetes (GKE)

Hướng dẫn đầy đủ: [`docs/guide/vi/03-gke.md`](docs/guide/vi/03-gke.md).

```bash
cp k8s/config.example.env k8s/config.env          # TARGET=gke, project, region…
k8s/gke/00-setup-project.sh && k8s/gke/10-create-cluster.sh && k8s/gke/20-build-push.sh
k8s/bin/deploy.sh                                 # Kafka, catalog, ClickHouse, Grafana, topic
k8s/bin/ingest-job.sh -d -n backfill --start-date 2024-01-01 --end-date 2024-01-28 --skip-existing
k8s/bin/pipeline.sh batch                         # Silver → Gold → bùng nổ
k8s/bin/reports.sh                                # → docs/cluster/*.md (+ .vi.md)
k8s/bin/exp-scaleout.sh ; KILL_BROKER=1 k8s/bin/exp-fault.sh
k8s/bin/pipeline.sh live-start                    # GDELT live (sau khi đã xử lý xong lịch sử)
k8s/gke/pause.sh                                  # không tốn tiền VM khi rảnh; resume.sh để chạy tiếp
```

## Bắt đầu nhanh — local (Docker Compose)

Cần có: Linux, macOS hoặc Windows + WSL2; Docker Engine 24+ kèm Compose v2; Python 3.10+;
git; RAM 12 GB (còn trống khoảng 8 GB); các cổng 9092, 4566, 8123, 3000 chưa bị chiếm.
Mọi lệnh chạy từ thư mục gốc của repo.

Muốn kiểm tra nhanh cả pipeline, ở bước 2 chỉ chạy lệnh có `GDELT_MAX_FILES=4` (dữ liệu
1 giờ), rồi làm bước 3–7. Khi đó chưa đủ lịch sử nên sẽ không có cửa sổ nào được coi là
bùng nổ. Hướng dẫn chi tiết và lỗi thường gặp:
[`docs/guide/vi/01-local.md`](docs/guide/vi/01-local.md).

```bash
git clone https://github.com/ngoctrung05/GDELT-Nhom17.git gdelt && cd gdelt

# 0. Khởi động stack (Kafka :9092, LocalStack S3 :4566, ClickHouse :8123, Grafana :3000)
docker compose up -d

# 1. Môi trường Python + tạo topic (broker tắt auto-create)
python3 -m venv .venv && .venv/bin/pip install -r src/ingestion/requirements.txt
./scripts/create_topics.sh

# 2. Nạp một ngày UTC (96 slot 15 phút, Events + GKG): zip gốc → S3, dòng → Kafka
./scripts/run_ingestion.sh 2024-01-01
GDELT_MAX_FILES=4 ./scripts/run_ingestion.sh 2024-01-01   # chỉ giờ đầu tiên

# 3. Build Silver (Iceberg) từ Kafka
./scripts/build_silver.sh
./scripts/build_gkg_silver.sh

# 4. Báo cáo chất lượng dữ liệu
./scripts/run_dq_report.sh

# 5. Tổng hợp Gold theo cửa sổ 15m/1h/24h
./scripts/run_streaming.sh

# 6. Bùng nổ + chức năng bắt buộc (cửa sổ gần nhất mỗi độ chi tiết)
./scripts/run_bursts.sh --all --top 15
#    hoặc trên ClickHouse: SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20)

# 7. Dashboard: http://localhost:3000

# 8. Chạy live + đo độ trễ đầu-cuối, rồi báo cáo phân tích
./scripts/run_live_demo.sh 2024-01-08 30 48
./scripts/run_analytics_report.sh
```

Stack local cộng một job Spark cần khoảng 6–8 GB RAM. Danh sách biến môi trường
và ghi chú chi tiết: xem [README tiếng Anh](README.md#environment-variables).

## Bước tiếp theo

- **So sánh Flink và Spark** từ `src/streaming/gdelt_aggregations.sql`.
- **Mở rộng thêm**: tăng số partition Kafka (`gdelt-events-raw` có 3, giới hạn
  song song khi đọc) và micro-batch lớn hơn để giảm chi phí checkpoint/MERGE cố
  định mỗi batch thấy trong kết quả scale-out.
