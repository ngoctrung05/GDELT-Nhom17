# 4. Đọc dữ liệu, dashboard và báo cáo

Lệnh được viết cho Kubernetes (`k8s/bin/…`, hướng dẫn 2–3), kèm lệnh tương ứng
cho Docker Compose ở chỗ khác nhau (hướng dẫn 1).

## 4.1 Dữ liệu nằm ở đâu

| Lớp | Kubernetes (GKE) | Docker Compose | Nội dung |
|---|---|---|---|
| Raw zone | `gs://<project>-gdelt-raw/gdelt/v2/{events,gkg}/YYYY/MM/DD/<slot>.zip` | LocalStack `s3://gdelt-raw/…` | File zip gốc của GDELT, ghi một lần, sha256 trong metadata |
| Kafka | topic `gdelt-events-raw`, `gdelt-gkg-raw`, `gdelt-aggregates-gold`, `gdelt-bursts` | như trên | Envelope (raw), changelog tổng hợp và burst |
| Silver (Iceberg) | `gs://<project>-gdelt-lake/warehouse/silver/…` | `s3://gdelt-lake/warehouse/silver/…` | `gdelt_events` (1 dòng/sự kiện), `gdelt_gkg` (1 dòng/bài báo) |
| Gold (Iceberg) | `…/warehouse/gold/…` | như trên | các tổng hợp theo cửa sổ + `gdelt_burst_scores` |
| Serving | ClickHouse `gdelt.*` | như trên | các bảng Grafana truy vấn |
| Checkpoint | `gs://<project>-gdelt-lake/checkpoints/` | volume `spark-checkpoints` | offset streaming + state |

Duyệt và đo dung lượng:

```bash
gcloud storage ls gs://<project>-gdelt-raw/gdelt/v2/gkg/2024/01/
gcloud storage du -s gs://<project>-gdelt-raw gs://<project>-gdelt-lake
k8s/bin/status.sh                       # số message Kafka, số dòng/dung lượng ClickHouse
```

**Dung lượng dữ liệu đã xử lý để ghi vào báo cáo.** GDELT phát hành CSV dạng
nén; dung lượng giải nén ≈ 3,1 × dung lượng nén (đã đo). Báo cáo cả hai:
`nén = gcloud storage du -s gs://…-raw` và `giải nén ≈ 3,1 × nén`, kèm số dòng
trong báo cáo chất lượng dữ liệu.

## 4.2 Dashboard Grafana

Mở bằng `k8s/bin/port-forward.sh` → <http://localhost:3000> (Compose: mở thẳng).
Dashboard *GDELT Global News Event Stream* (trang chủ).

Điều khiển (góc trên bên trái): **Window** = granularity mà các panel đọc
(`15m`, `1h`, `24h`); **Subjects** = loại chủ thể trong bảng rising topics. Bộ
chọn thời gian lọc theo **event time** (lúc GDELT công bố tin), nên với dữ liệu
backfill hãy chọn các ngày năm 2024; với dữ liệu live chọn *Last 24 hours*.

| Hàng | Panel | Cách đọc |
|---|---|---|
| 1 | Events / News articles | tổng trong khoảng đã chọn (số sự kiện distinct chính xác, số bài GKG) |
| 1 | Bursts in latest window | số chủ thể bị gắn cờ burst trong cửa sổ mới nhất đã chấm điểm |
| 1 | Latest window | cửa sổ mới nhất hiện có — tiến lên trong lúc replay/live |
| 1 | End-to-end latency p50 / p95 | 3 giờ gần nhất theo giờ thật: từ lúc đẩy vào Kafka → thấy được trong ClickHouse |
| 2 | Event counts by country | 8 quốc gia đứng đầu theo cửa sổ; đỉnh = mức chú ý của báo chí vào quốc gia đó |
| 2 | Event-category distribution | các nhóm CAMEO gốc (tuyên bố, biểu tình, xung đột, …) |
| 3 | **Rising topics** | hàm bắt buộc của đề: chủ thể có tỉ lệ tăng mạnh nhất so với baseline của chính nó. `observed` so với `expected` bài báo, `lift` = tỉ số, `z` = số độ lệch chuẩn trên mức bình thường, `burst` = vượt mọi ngưỡng |
| 3 | Where the news happens | bản đồ các ô 1°, kích thước bong bóng = số sự kiện |
| 4 | Media attention: top themes | tỉ lệ bài báo theo theme qua thời gian (đã ẩn các theme phân loại chung chung) |
| 4 | Bursts per window | số chủ thể burst, xếp chồng theo loại — đỉnh đánh dấu thời điểm có tin lớn |
| 5 | Geographical concentration | *số quốc gia hiệu dụng* (1/HHI): thấp = tin tập trung vào ít quốc gia; tỉ lệ của quốc gia đứng đầu |
| 6 | Latency / processing rate / ingest rate / lag | sức khoẻ pipeline theo giờ thật (3 giờ gần nhất) |

Để đưa vào báo cáo: menu panel → *Share → Snapshot* hoặc *Inspect → Data →
Download CSV*; ảnh chụp lúc demo replay là bằng chứng cho yêu cầu "một sự kiện
nổi lên được nhìn thấy trên dashboard".

## 4.3 Truy vấn lớp serving (ClickHouse)

```bash
k8s/bin/ch.sh "<SQL>"          # Compose: docker exec gdelt-clickhouse clickhouse-client --query "<SQL>"
k8s/bin/ch.sh                  # chế độ tương tác
```

Luôn dùng `FINAL` (hoặc các view) với các bảng `*_agg`/`burst_scores`: đây là
bảng ReplacingMergeTree, bản sửa mới nhất của mỗi key mới là giá trị đúng.

```sql
-- Hàm bắt buộc: rising topics trong cửa sổ 1 giờ mới nhất
SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);

-- … trong một cửa sổ cụ thể
SELECT subject_type, subject, observed, round(expected,1) AS expected,
       round(lift,2) AS lift, round(zscore,2) AS z, is_burst
FROM gdelt.burst_scores FINAL
WHERE granularity = '1h' AND window_start = '2024-01-07 23:00:00'
ORDER BY zscore DESC LIMIT 20;

-- Số sự kiện theo quốc gia theo ngày
SELECT toDate(window_start) AS day, country, distinct_events
FROM gdelt.gold_country_agg FINAL
WHERE granularity = '24h' ORDER BY day, distinct_events DESC LIMIT 50;

-- Mức chú ý của một theme theo thời gian (tỉ lệ trên tổng số bài)
SELECT t.window_start, t.doc_count, round(t.doc_count / tot.doc_count, 4) AS share
FROM gdelt.gold_topic_agg AS t FINAL
JOIN (SELECT window_start, doc_count FROM gdelt.gold_topic_agg FINAL
      WHERE granularity = '1h' AND topic_type = 'total') AS tot USING window_start
WHERE t.granularity = '1h' AND t.topic_type = 'theme' AND t.topic = 'ELECTION'
ORDER BY t.window_start;

-- Mức độ tập trung địa lý theo ngày
SELECT window_start, effective_countries, top_country, top_share
FROM gdelt.geo_concentration WHERE granularity = '24h' ORDER BY window_start;

-- Latency đầu-cuối theo loại tổng hợp (mỗi micro-batch một mẫu)
SELECT record_type, count() AS batches,
       round(quantile(0.5)(end_to_end_s), 1) AS p50_s, round(quantile(0.95)(end_to_end_s), 1) AS p95_s
FROM gdelt.pipeline_latency_batches
WHERE inserted_at > now() - INTERVAL 6 HOUR GROUP BY record_type;

-- Throughput và lag của Spark theo từng query
SELECT query, count() AS batches, round(avg(processed_rows_per_sec)) AS rows_per_s,
       max(kafka_lag) AS max_lag, max(state_rows) AS state_rows
FROM gdelt.stream_progress WHERE num_input_rows > 0 GROUP BY query;
```

Truy cập qua HTTP (script, notebook): khi `port-forward.sh` đang chạy,
`curl -u gdelt:<CLICKHOUSE_PASSWORD> 'http://localhost:18123/' --data-binary "SELECT 1"`.

## 4.4 Truy vấn lake (Iceberg qua Spark SQL)

```bash
k8s/bin/spark-job.sh tools/lake_query.py "SHOW TABLES IN lake.gold"
./scripts/lake_query.sh "SHOW TABLES IN lake.gold"            # Compose
```

Ví dụ (mỗi câu lệnh là một tham số):

```sql
SELECT count(*), min(event_time), max(event_time) FROM lake.silver.gdelt_events
SELECT pub_date, count(*) FROM lake.silver.gdelt_gkg GROUP BY 1 ORDER BY 1
SELECT explode(themes) AS theme, count(*) AS n FROM lake.silver.gdelt_gkg GROUP BY 1 ORDER BY n DESC LIMIT 20
DESCRIBE TABLE lake.silver.gdelt_gkg
-- Metadata Iceberg: mọi lần commit vào bảng (mỗi micro-batch MERGE một lần)
SELECT committed_at, snapshot_id, operation, summary['added-records'] FROM lake.gold.gdelt_window_country_counts.snapshots ORDER BY committed_at DESC LIMIT 10
```

Silver giữ lại cả các dòng bị gắn cờ: lọc `WHERE is_valid` để lấy dữ liệu sạch,
xem cột `dq_flags` để biết lý do.

## 4.5 Các báo cáo được sinh ra

Kubernetes: `k8s/bin/reports.sh` ghi vào `docs/cluster/` (script tự cập nhật
Silver trước, để cả những bản ghi đến qua stream live/replay cũng được đối
chiếu; `--no-silver` để bỏ qua bước này). Mỗi báo cáo có thêm một bản
tiếng Việt nằm cạnh (`<tên>.vi.md`, sinh bởi `src/common/report_vi.py`). Compose: các script
`scripts/run_*_report.sh` ghi vào `docs/`.

| File | Các phần | Thế nào là "tốt" |
|---|---|---|
| `data_quality_report.md` | kiểm kê raw zone theo ngày; Silver: số dòng, bản trùng, tỉ lệ hợp lệ, cờ lỗi, kiểm tra thời gian, mã quốc gia, tỉ lệ null; hồ sơ GKG (top theme/người/tổ chức, khối lượng theo ngày) | 0 key trùng, ≈ 100% hợp lệ, mỗi slot một file raw |
| `gold_validation.md` | Events Gold ↔ Silver theo granularity, top-5 quốc gia, tổng theo nhóm sự kiện | mọi dòng `OK`, `EXACT`, `MATCHES` |
| `analytics_report.md` | thiết kế; đối chiếu topic và geo; tính lại điểm burst; rising topics theo granularity; số dòng serving; latency live + tiến độ streaming | đối chiếu `OK`; tính lại `OK`; bảng latency có số sau một lần chạy live/replay |
| `experiments/scaleout-*/results.md` | số executor, thời gian tổng, thời gian xử lý, speedup, events/giây | speedup tăng theo số executor (dưới tuyến tính là bình thường: shuffle, số partition Kafka = 3/6, MERGE chạy trên driver) |
| `experiments/fault-*/report.md` | timeline, số giây driver phục hồi, bằng chứng replay, các batch quanh thời điểm kill, đối chiếu | phục hồi ≈ 30–60 giây; có `replay=N` (một batch chạy lại); đối chiếu vẫn EXACT |

### Diễn giải báo cáo fault (ngữ nghĩa xử lý)

* Bảng replay cho biết driver mới thấy gì trong checkpoint, ví dụ
  `last_planned=2 last_committed=1 replay=2`: batch 2 đã được lên kế hoạch
  (đã ghi offset) nhưng chưa commit khi driver chết, nên driver mới chạy lại
  batch 2 với đúng các offset Kafka đó → nguồn là **at-least-once**. (Đo trên
  k3d: driver phục hồi sau 33 giây, `replay=2`.)
* Đối chiếu vẫn **EXACT** = việc xử lý lại không gây đếm trùng, vì mọi sink đều
  là upsert lũy đẳng (Iceberg `MERGE` theo key cửa sổ, ClickHouse
  `ReplacingMergeTree`) → **kết quả lưu trữ effectively exactly-once**.
* Kill executor: task chạy lại trên executor thay thế; thường không thấy gián
  đoạn. Kill broker: leader chuyển sang replica đồng bộ (RF 3, min ISR 2); không
  mất bản ghi nào đã được xác nhận.

## 4.6 Ghép bằng chứng vào báo cáo cuối kỳ

| Phần báo cáo | Bằng chứng |
|---|---|
| Kiến trúc & thiết kế streaming (15%) | `docs/architecture.vi.md` |
| Pipeline nạp dữ liệu (15%) | kiểm kê raw zone, log backfill, tốc độ nạp từ `kafka_offsets` |
| Lưu trữ & mô hình dữ liệu (10%) | architecture §3, kết quả DESCRIBE, báo cáo chất lượng dữ liệu |
| Tính đúng của xử lý streaming (20%) | `gold_validation.md`, phần đối chiếu trong `analytics_report.md`, kết quả watermark (`streaming_report.md`) |
| Phân tích (10%) | bảng rising topics, ảnh chụp Grafana, panel burst |
| Throughput & khả năng mở rộng (15%) | `scaleout-*/results.md`, các truy vấn `stream_progress` |
| Chịu lỗi & phục hồi (10%) | `fault-*/report.md` |
| Dashboard, báo cáo, thuyết trình (5%) | ảnh chụp Grafana lúc demo replay |
