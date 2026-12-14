# 1. Chạy local bằng Docker Compose

Toàn bộ pipeline chạy trên một laptop: Kafka, LocalStack (S3), Postgres (catalog
của Iceberg), các job Spark, ClickHouse và Grafana. Miễn phí; phù hợp để phát
triển và demo trên vài ngày dữ liệu. Cách này **không** đáp ứng yêu cầu
Kubernetes/cloud của môn học — phần đó ở hướng dẫn 3.

## 1.1 Yêu cầu

| | Tối thiểu | Đo trên laptop phát triển |
|---|---|---|
| Hệ điều hành | Linux, macOS hoặc Windows + WSL2 | Ubuntu, kernel 7.0 |
| RAM | 12 GB (trống 8 GB cho stack + một job Spark) | 14 GB |
| Ổ đĩa | Trống 20 GB cho mỗi tuần dữ liệu | — |
| Phần mềm | Docker Engine 24+ kèm Compose v2, Python 3.10+, git, curl | Docker 28, Python 3.14 |

Kiểm tra:

```bash
docker version --format '{{.Server.Version}}'
docker compose version
python3 --version
```

## 1.2 Khởi động lần đầu

```bash
git clone https://github.com/ngoctrung05/GDELT-Nhom17.git gdelt && cd gdelt

# Môi trường Python cho các công cụ chạy trên máy (producer, báo cáo)
python3 -m venv .venv
.venv/bin/pip install -r src/ingestion/requirements.txt

# Bật các dịch vụ (lần đầu tải khoảng 3 GB image)
docker compose up -d
docker compose ps              # kafka, s3, lake-catalog, clickhouse, grafana: Up

# Tạo topic Kafka (tự động tạo topic đã bị tắt có chủ đích)
./scripts/create_topics.sh
```

Các cổng trên laptop: Kafka `localhost:9092`, S3 `localhost:4566`, ClickHouse
`localhost:8123`, Grafana `localhost:3000`.

## 1.3 Nạp dữ liệu

Mỗi ngày (UTC) gồm 96 slot 15 phút × 2 feed (Events + GKG), khoảng 0,5 GB nén.
Mỗi file được lưu vào raw zone S3 trước, sau đó mới đẩy vào Kafka.

```bash
# một ngày (~5 phút)
./scripts/run_ingestion.sh 2024-01-01

# nhiều ngày một lần (chỉ MỘT tiến trình, theo thứ tự ngày — xem lưu ý)
.venv/bin/python src/ingestion/gdelt_producer.py \
    --start-date 2024-01-01 --end-date 2024-01-07 --skip-existing

# lấy mẫu nhanh: 2 giờ đầu của một ngày
GDELT_MAX_FILES=8 ./scripts/run_ingestion.sh 2024-01-01
```

* `--skip-existing` giúp backfill chạy tiếp được: slot nào đã có trong raw zone
  thì bỏ qua, không đẩy vào Kafka lần hai. Nếu lệnh bị dừng (mất mạng, Ctrl-C),
  chạy lại đúng lệnh đó.
* Nạp các ngày **theo thứ tự thời gian và trong một tiến trình**: job Gold
  streaming dùng watermark theo event time, nạp xen kẽ các tuần sẽ khiến dữ
  liệu bị coi là "đến muộn".

## 1.4 Xử lý

```bash
./scripts/build_silver.sh            # Events -> lake.silver.gdelt_events
./scripts/build_gkg_silver.sh        # GKG    -> lake.silver.gdelt_gkg
./scripts/run_streaming.sh           # Gold: 4 loại tổng hợp x cửa sổ 15m/1h/24h
./scripts/run_bursts.sh --all --top 15   # điểm burst + câu trả lời "rising topics"
```

Lệnh cuối in ra các bảng như:

```
=== Rising topics — 1h window starting 2024-01-07 23:00:00 UTC ===
type          subject             observed  expected    lift       z burst
person        a pendle hill             54       0.0   55.00   54.00   YES
```

## 1.5 Xem kết quả

* Dashboard: <http://localhost:3000> (xem không cần đăng nhập; tài khoản admin
  `admin` / `admin`). Chỉnh khoảng thời gian về những ngày đã nạp (mặc định
  2024-01-01 → 2024-01-09).
* SQL trên lớp serving:
  ```bash
  docker exec -it gdelt-clickhouse clickhouse-client
  SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);
  ```
* SQL trên lake (Iceberg):
  ```bash
  ./scripts/lake_query.sh "SELECT count(*) FROM lake.silver.gdelt_gkg"
  ```
* Báo cáo (Markdown trong `docs/`):
  ```bash
  ./scripts/run_dq_report.sh             # data_quality_report.md
  ./scripts/run_analytics_report.sh      # analytics_report.md
  ./scripts/run_streaming_validation.sh  # streaming_report.md (~20 phút)
  ```

Hướng dẫn 4 giải thích từng panel, bảng và báo cáo.

## 1.6 Demo live / giả lập live kèm đo latency

Nạp một ngày **chưa có** trong pipeline với tốc độ cố định, trong khi các job
streaming chạy liên tục; script in ra latency đầu-cuối:

```bash
./scripts/run_live_demo.sh 2024-01-08 20 48     # 48 slot, 20 giây/slot (~16 phút)
KEEP_RUNNING=1 ./scripts/run_live_demo.sh ...   # giữ job chạy để xem dashboard
```

## 1.7 Dừng, khởi động lại, dọn dẹp

```bash
docker compose stop        # dừng, giữ dữ liệu
docker compose start       # chạy lại
docker compose down        # xoá container, giữ volume
docker compose down -v     # xoá TẤT CẢ, kể cả volume dữ liệu
```

> **Quan trọng — LocalStack không lưu bền dữ liệu.** Bản LocalStack miễn phí
> giữ object S3 trong bộ nhớ: sau `docker compose down` hoặc khởi động lại máy,
> raw zone và file dữ liệu Iceberg biến mất, trong khi Kafka và catalog Iceberg
> (Postgres) vẫn còn. Các bảng Iceberg khi đó trỏ tới file không tồn tại.
> Phục hồi bằng:
> ```bash
> ./scripts/reset_lake.sh                 # xoá đăng ký các bảng bị treo
> # nạp lại (raw zone trống nên không slot nào bị bỏ qua)
> .venv/bin/python src/ingestion/gdelt_producer.py --start-date 2024-01-01 --end-date 2024-01-07
> ./scripts/build_silver.sh --rebuild && ./scripts/build_gkg_silver.sh --rebuild
> ./scripts/run_streaming.sh --reset && ./scripts/run_bursts.sh --all --reset
> ```
> Kafka cũng tự xoá bản ghi cũ hơn 7 ngày. Trên GKE, raw zone và lake nằm trên
> Google Cloud Storage nên không bị mất.

## 1.8 Lỗi thường gặp

| Hiện tượng | Nguyên nhân / cách xử lý |
|---|---|
| `Connection refused localhost:9092` | Stack chưa chạy: `docker compose up -d` |
| Producer: `bucket 'gdelt-raw' not reachable` | LocalStack đang khởi động lại; đợi 20 giây hoặc `docker compose restart s3` |
| Job Spark: `NotFoundException ... metadata.json` | Con trỏ Iceberg bị treo sau khi LocalStack khởi động lại — xem khung ở trên |
| Job treo sau dòng `[gold] done` | Đã sửa bằng `common.pipeline.shutdown()`; nếu vẫn gặp, `docker ps` rồi `docker stop` container `spark-run` |
| Panel Grafana trống | Khoảng thời gian không trùng ngày đã nạp, hoặc ClickHouse chưa có dữ liệu: `./scripts/apply_clickhouse_schema.sh --reset` |
| Laptop bị treo | Thiếu RAM: tắt Grafana (`docker compose stop grafana`) và chỉ chạy một job Spark mỗi lúc |
