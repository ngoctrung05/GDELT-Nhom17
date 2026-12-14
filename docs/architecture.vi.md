# Kiến trúc — Global News Event Stream Analytics with GDELT

*[English](architecture.md)*

> **Câu hỏi nghiệp vụ.** Làm sao để một nền tảng streaming phân tán phát hiện được các
> sự kiện mới nổi và những thay đổi lớn trong mức độ chú ý của báo chí toàn cầu, với độ
> trễ thấp và khôi phục đúng sau sự cố?

Tài liệu này mô tả hệ thống **đang chạy trên Google Kubernetes Engine (GKE)**, cập nhật
tới 12/12/2026: luồng dữ liệu, lý do chọn từng công nghệ, mô hình dữ liệu, ngữ nghĩa xử lý,
kết quả đo và hạn chế.

Tài liệu liên quan: [experiment_scenarios.vi.md](experiment_scenarios.vi.md) (thí nghiệm) ·
[cluster/](cluster/) (báo cáo bằng chứng).

**Mục lục:** [1. Luồng dữ liệu](#1-luồng-dữ-liệu-từ-đầu-đến-cuối) ·
[2. Chọn công nghệ](#2-chọn-công-nghệ-và-lý-do) ·
[3. Mô hình dữ liệu](#3-mô-hình-dữ-liệu) ·
[4. Thời gian và cửa sổ](#4-thời-gian-và-cửa-sổ) ·
[5. Ngữ nghĩa xử lý, chịu lỗi](#5-ngữ-nghĩa-xử-lý-và-chịu-lỗi) ·
[6. Phân tích](#6-phân-tích) ·
[7. Giám sát và độ trễ](#7-giám-sát-và-độ-trễ) ·
[8. Dung lượng và hiệu năng](#8-dung-lượng-và-hiệu-năng-đã-đo) ·
[9. Triển khai](#9-triển-khai) ·
[10. Hạn chế](#10-hạn-chế-đã-biết) ·
[11. Thuật ngữ](#11-thuật-ngữ)

---

## 1. Luồng dữ liệu từ đầu đến cuối

```mermaid
flowchart LR
  subgraph SRC["Nguồn"]
    G["GDELT 2.0<br/>file Events + GKG mỗi 15 phút"]
  end
  subgraph ING["Nạp dữ liệu"]
    P["gdelt_producer.py<br/>backfill / live / có nhịp"]
    R["replay.py<br/>phát lại từ raw zone"]
  end
  subgraph STO["Lưu trữ"]
    S3[("Raw zone trên GCS<br/>file zip gốc, ghi một lần")]
    K[["Kafka 3 broker<br/>gdelt-events-raw · gdelt-gkg-raw"]]
    L[("Iceberg trên GCS<br/>Silver + Gold<br/>catalog Postgres")]
  end
  subgraph PRO["Xử lý bằng Spark"]
    SV["Silver<br/>chuẩn hóa, khử trùng"]
    GD["Gold, cửa sổ 15m/1h/24h<br/>country · category · geo · topic"]
    BD["Phát hiện bùng nổ"]
  end
  subgraph SER["Phục vụ truy vấn"]
    KG[["Kafka<br/>gdelt-aggregates-gold · gdelt-bursts"]]
    CH[(ClickHouse)]
    GF[Grafana]
  end
  G --> P --> S3
  P --> K
  S3 --> R --> K
  K --> SV --> L
  K --> GD --> L
  GD --> KG
  KG -->|"cửa sổ vừa thay đổi"| BD
  L -->|"lịch sử Gold"| BD
  BD --> L
  BD --> KG
  KG --> CH --> GF
```

**Một file GDELT đi qua hệ thống như sau:**

1. **Producer** tải file zip, **lưu nguyên bản lên GCS trước**, rồi tách từng dòng và đẩy
   vào Kafka.
2. **Spark Gold** đọc Kafka liên tục, cộng dồn theo cửa sổ 15 phút / 1 giờ / 24 giờ.
3. Mỗi micro-batch được ghi vào hai nơi: `MERGE` vào bảng **Iceberg** (lưu lịch sử), rồi
   gửi giá trị mới sang topic Kafka `gdelt-aggregates-gold` (để phục vụ truy vấn).
4. **Job bùng nổ** nghe topic này để biết cửa sổ nào vừa thay đổi, đọc lịch sử từ Iceberg
   và chấm điểm lại các cửa sổ đó.
5. **ClickHouse** tự đọc hai topic kết quả; **Grafana** truy vấn ClickHouse.
6. **Spark Silver** chạy riêng theo đợt: chuẩn hóa từng bản ghi vào Iceberg. Silver là dữ
   liệu chi tiết và là **chuẩn để đối soát** Gold.

Silver và Gold cùng đọc từ Kafka, độc lập với nhau. Vì vậy khi hai bên cho cùng một con số,
đó là bằng chứng thật về tính đúng đắn.

Kiến trúc này theo đúng tham chiếu của đề bài (`GDELT → Downloader → Kafka → Flink/Spark
Streaming → Iceberg → Druid/ClickHouse → Dashboard`), với lựa chọn là Spark và ClickHouse.

| Tầng | Thành phần | Code / cấu hình |
|---|---|---|
| Nạp dữ liệu | Producer: Events + GKG, backfill, theo dõi live, chạy có nhịp, chạy tiếp khi dở dang | `src/ingestion/gdelt_producer.py` |
| | Phát lại từ raw zone | `src/ingestion/replay.py` |
| Raw zone | GCS hoặc S3, ghi một lần, kèm sha256 | `src/storage/raw_archive.py` |
| Message bus | Kafka 3.9 (KRaft) | `k8s/base/kafka.yaml`, `k8s/bin/create-topics.sh` |
| Silver | Iceberg: sự kiện, bài báo GKG | `src/silver/silver_job.py`, `src/silver/gkg_silver_job.py` |
| Gold | 4 query streaming | `src/streaming/window_aggregations.py` |
| Phân tích | Bùng nổ, chủ đề nổi lên | `src/analytics/burst_detection.py` |
| Phục vụ | ClickHouse: Kafka engine → ReplacingMergeTree, view | `docker/clickhouse/init/*.sql` |
| Dashboard | Grafana 11.3, tạo bằng code | `docker/grafana/` |
| Giám sát | Tiến độ Spark, Kafka lag, nhật ký độ trễ | `src/common/metrics.py`, `src/monitoring/kafka_lag.py` |
| Đối soát | Gold ↔ Silver, tính lại điểm bùng nổ | `src/streaming/validate_gold.py`, `src/analytics/validate_w6.py` |

---

## 2. Chọn công nghệ và lý do

| Quyết định | Chọn | Vì sao (và đã loại gì) |
|---|---|---|
| Dữ liệu | GDELT **2.0** Events (61 cột) + **GKG 2.1** (27 cột) | 2.0 ra file mỗi 15 phút với thời điểm UTC đầy đủ (`dateadded`), nên cửa sổ 15 phút mới có ý nghĩa. Bản 1.0 (58 cột, chỉ có ngày) từng bị nạp nhầm ở tuần 3–5 và đã thay. GKG cung cấp theme, người, tổ chức và chiếm khoảng 98% dung lượng. |
| Message bus | Kafka (KRaft) | Log phát lại được, mỗi consumer giữ offset riêng: đây là nền tảng cho replay, backfill và khôi phục. KRaft bỏ được ZooKeeper. |
| Raw zone | GCS trên GKE; LocalStack khi chạy trên máy cá nhân | Rẻ, bền, tách khỏi vòng đời cluster. Đổi nơi lưu bằng biến `RAW_STORE`. MinIO bị loại vì năm 2025 ngừng phát hành công khai image và binary. |
| Định dạng bảng | Apache Iceberg v2, catalog JDBC trên Postgres | `MERGE INTO` có ACID nên ghi lại không bị trùng; phân vùng theo ngày; có snapshot. Catalog JDBC đỡ phải chạy Hive Metastore. |
| Xử lý | Spark Structured Streaming 3.5 | Một engine cho cả batch (Silver, đối soát, chấm điểm lịch sử) và streaming, nên dùng chung được code. Flink có độ trễ thấp hơn, nhưng nguồn chỉ ra file 15 phút một lần nên đó không phải điểm nghẽn. |
| Nơi giữ state | RocksDB | Query topic phải nhớ rất nhiều nhóm (cửa sổ × chủ đề) trong 48 giờ, quá lớn cho state mặc định nằm trong heap của JVM. |
| Phục vụ truy vấn | ClickHouse 24.8 | Tổng hợp nhanh trên hàng chục triệu dòng; tự đọc Kafka, không cần connector; `ReplacingMergeTree` khớp với kiểu dữ liệu "bản mới thay bản cũ". Druid cần nhiều service hơn cho cùng vai trò. |
| Dashboard | Grafana 11.3 | Cấu hình bằng code, có plugin ClickHouse và bản đồ. |
| Triển khai | StatefulSet / Job thuần trên GKE | Không dùng operator (Strimzi, Spark Operator): ít thành phần phải cài và debug hơn. Spark đã có sẵn khả năng tự tạo pod executor. |

**Vì sao cần cả Iceberg lẫn ClickHouse?** Iceberg là nơi lưu lịch sử chuẩn, rẻ, dùng để tính
lại và đối soát. ClickHouse trả lời nhanh cho dashboard. Nếu mất ClickHouse, dữ liệu gốc
vẫn còn đủ trong Iceberg.

---

## 3. Mô hình dữ liệu

### 3.1 Raw zone (bất biến)

```
gs://<bucket-raw>/gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip
gs://<bucket-raw>/gdelt/v2/gkg/YYYY/MM/DD/YYYYMMDDHHMMSS.gkg.csv.zip
```

- Giữ nguyên file zip gốc; file đã có thì không bao giờ ghi đè. Bucket bật versioning để
  phòng trường hợp ghi nhầm.
- Mỗi file kèm metadata: `sha256`, `source-url`, `feed`, `archived-at`.
- Producer lưu raw **trước** khi đẩy Kafka, nên không có dòng dữ liệu nào thiếu bản gốc.
- `--skip-existing` bỏ qua các file đã có, nhờ đó backfill chạy tiếp được mà không đẩy
  trùng vào Kafka.

### 3.2 Kafka topic

| Topic | Partition | Khóa | Nội dung |
|---|---|---|---|
| `gdelt-events-raw` | 3 | `globaleventid` | Mỗi tin một sự kiện, đủ 61 trường trong `raw{…}` |
| `gdelt-gkg-raw` | 6 | `gkgrecordid` | Mỗi tin một bài báo, chỉ giữ các trường cần dùng (~1,1 KB). Cột GCAM (~8,8 KB/dòng) chỉ nằm ở raw zone |
| `gdelt-aggregates-gold` | 6 | `<loại>\|<khóa cửa sổ>` | Mọi lần cập nhật của các bảng Gold (changelog) |
| `gdelt-bursts` | 3 | `burst\|<khóa cửa sổ>\|<đối tượng>` | Mọi lần cập nhật điểm bùng nổ |
| `gdelt-aggregates-demo` | 3 | — | Dành cho thí nghiệm, dashboard không đọc |
| `gdelt-events-silver` | 3 | — | Để dành, chưa dùng (Silver nằm ở Iceberg) |

Trên GKE: replication factor 3, min ISR 2, giữ dữ liệu 14 ngày. Mỗi tin có `source_file` (slot
15 phút); mỗi dòng Silver có `raw_s3_key`, nên luôn truy ngược được về file gốc.

### 3.3 Iceberg (catalog `lake`)

| Bảng | Mỗi dòng là | Phân vùng | Ghi chú |
|---|---|---|---|
| `silver.gdelt_events` | một sự kiện | ngày của `event_time` | 75 cột = 61 cột gốc đã ép kiểu + 14 cột thêm (thời gian, nguồn gốc, cờ chất lượng). Khóa MERGE `(globaleventid, event_date)` |
| `silver.gdelt_gkg` | một bài báo | ngày của `pub_time` | Mảng theme/person/organization, địa điểm, tone. Khóa MERGE `(gkgrecordid, pub_date)` |
| `gold.gdelt_window_country_counts` | độ chi tiết × cửa sổ × quốc gia | ngày của `window_start` | Số sự kiện, số sự kiện phân biệt, tone, lượt nhắc, Goldstein |
| `gold.gdelt_window_category_counts` | … × nhóm CAMEO gốc | 〃 | Số sự kiện, số quốc gia |
| `gold.gdelt_window_geo_cells` | … × ô 1° × 1° | 〃 | Lưới theo nơi diễn ra hành động |
| `gold.gdelt_window_topic_counts` | … × (loại, chủ đề) | 〃 | Số bài theo theme/person/organization, kèm một dòng `total` là tổng số bài của cửa sổ |
| `gold.gdelt_burst_scores` | … × (loại, đối tượng) | 〃 | Tỉ lệ, trung bình và độ lệch lịch sử, lift, z, `is_burst` |

Silver **không xóa dòng lỗi** mà gắn cờ (`dq_flags`, `is_valid`), để đo được chất lượng dữ
liệu và có thể xem lại. Mỗi dòng Gold mang hai mốc giờ thật để đo độ trễ: `updated_at` (Spark
xử lý) và `max_ingest_ts` (lúc bản ghi mới nhất vào Kafka).

### 3.4 ClickHouse (database `gdelt`)

```
topic Kafka → bảng Kafka engine (gold_agg_queue, burst_queue)
            → materialized view
            → bảng ReplacingMergeTree(updated_at):
              gold_country_agg, gold_category_agg, gold_geo_agg, gold_topic_agg, burst_scores
```

Với mỗi khóa, bản có `updated_at` mới nhất được giữ, giống với `MERGE` ở Iceberg. Các view:

- `rising_topics(granularity, n)`: **chức năng bắt buộc của đề bài**
- `geo_concentration`: mức độ tập trung địa lý
- `pipeline_latency`, `pipeline_latency_batches`: độ trễ từng bản ghi và từng micro-batch
- Bảng số liệu vận hành: `stream_progress`, `kafka_offsets`

---

## 4. Thời gian và cửa sổ

- **Thời gian sự kiện (event time)** là slot 15 phút mà GDELT đăng tin: `dateadded` với
  Events, `date` với GKG. Vì vậy cửa sổ đo **mức độ chú ý của báo chí**, không phải ngày sự
  việc xảy ra.
- **Ngày xảy ra** (`sqldate`) được giữ ở cột `occurred_date`. Không dùng làm trục cửa sổ vì chỉ
  có ngày, không có giờ, và báo chí hay nhắc lại việc cũ từ nhiều tháng trước.
- **Cửa sổ** không chồng lấn (tumbling): 15 phút, 1 giờ, 24 giờ. Mỗi dòng được nhân thành 3
  dòng, mỗi dòng cho một cỡ cửa sổ, vì Spark không gộp đúng nếu nhóm theo nhiều cột cửa sổ
  cùng lúc.
- **Watermark 48 giờ:** dữ liệu chậm hơn mốc mới nhất quá 48 giờ có thể bị bỏ. Mức này đủ
  rộng cho backfill và cho việc GDELT gửi lại slot cũ. Đổi lại, state phải giữ lâu hơn.
- **Chế độ `update`:** kết quả từng phần được đẩy ra sau mỗi micro-batch, nên dashboard không
  phải đợi cửa sổ đóng.

⚠️ **Hệ quả khi vận hành:** dữ liệu live đã đưa watermark sang tháng 12/2026. Không thể phát
lại dữ liệu 2024 vào job chính nữa, vì sẽ bị coi là đến muộn. Thí nghiệm phải dùng bảng và
checkpoint riêng (bảng có hậu tố).

---

## 5. Ngữ nghĩa xử lý và chịu lỗi

**Tóm tắt:** tầng xử lý là **at-least-once**, còn kết quả lưu trữ **tương đương
exactly-once**, vì ghi lại cùng một kết quả không làm thay đổi gì.

### 5.1 Vì sao chạy lại không bị sai

1. Trước khi chạy batch N, Spark ghi `offsets/N` vào checkpoint; chạy xong mới ghi `commits/N`.
2. Nếu driver chết giữa chừng, driver mới thấy có `offsets/N` mà chưa có `commits/N`, nên **chạy
   lại đúng batch N với cùng offset**. Log in ra `[gold:resume] … replay=N`.
3. Kết quả gửi đi là **giá trị tổng của cả cửa sổ**, không phải phần tăng thêm. Vì vậy ghi hai
   lần vẫn ra một giá trị: Iceberg dùng `MERGE` theo khóa, ClickHouse giữ bản mới nhất.

### 5.2 Các cơ chế

| Cơ chế | Tác dụng |
|---|---|
| Checkpoint Spark trên GCS | Driver mới ở node khác vẫn chạy tiếp được từ batch dở dang |
| `MERGE INTO` + ReplacingMergeTree | Xử lý lại không nhân đôi kết quả |
| Khử trùng: `MERGE` ở Silver, `dropDuplicatesWithinWatermark` ở GKG Gold | Bài báo bị phát lại không bị đếm hai lần |
| So số dòng của bảng tạm trước khi `MERGE` | Nếu lệch thì dừng batch để chạy lại, không âm thầm ghi thiếu |
| Kafka RF 3, min ISR 2, mỗi broker một node | Mất một broker vẫn đọc ghi bình thường |
| K8s Job (driver) + StatefulSet (Kafka, ClickHouse, Postgres) | Pod chết được tạo lại, gắn lại đúng ổ đĩa |
| Raw zone ghi một lần | Dựng lại được mọi tầng sau từ file gốc |

**Giới hạn cần biết:** `event_count` của Gold chỉ đúng khi mỗi slot Events được đẩy vào Kafka
một lần. Nếu producer đẩy trùng một slot, `event_count` sẽ tăng, còn `distinct_events` và
Silver vẫn đúng. Vì vậy backfill dùng `--skip-existing` và `exp-live.sh` chuyển từ nạp lịch sử
sang live mà không đẩy trùng slot.

### 5.3 Kết quả thí nghiệm trên GKE

| Sự cố | Kết quả |
|---|---|
| Giết executor (2 lần) | Spark tạo executor mới, job hoàn thành |
| Giết driver (2 lần) | Batch đầu tiên commit sau **155–159 s**, chạy lại đúng 1 batch, đối soát vẫn khớp tuyệt đối |
| Giết broker `kafka-1` (2 lần) | Job không lỗi, không mất dữ liệu |
| Xóa pod ClickHouse | Truy vấn lại được sau **28 s**, số dòng không đổi |
| Executor hết bộ nhớ (ngoài kế hoạch, 2 lần) | Job khôi phục từ checkpoint, dữ liệu vẫn khớp; khắc phục bằng cách tăng pod lên 6 GiB |

Trong ~159 s khôi phục driver, khoảng 107 s là chạy lại batch dở dang. Batch nhỏ hơn thì khôi
phục nhanh hơn, nhưng thông lượng thấp hơn.

### 5.4 Đối soát

Sau toàn bộ backfill, replay, sự cố và chạy live (12/12/2026):

| | Gold | Silver |
|---|---|---|
| Sự kiện | 7.815.135 | 7.815.135 |
| Bài báo | 8.543.365 | 8.543.365 |
| Sự kiện có tọa độ | 7.599.394 | 7.599.394 |

Khớp ở cả ba cỡ cửa sổ. Điểm bùng nổ cao nhất của mỗi cỡ cửa sổ được tính lại bằng Python
thuần và cũng khớp (sai số làm tròn). Chi tiết: [gold_validation.vi.md](cluster/gold_validation.vi.md),
[analytics_report.vi.md](cluster/analytics_report.vi.md).

---

## 6. Phân tích

| Yêu cầu của đề | Cách trả lời |
|---|---|
| Số sự kiện theo quốc gia/thời gian, phân bố loại | Gold `country`, `category` |
| Chủ đề, thực thể nổi lên; mức chú ý của báo chí | Gold `topic`, tính theo tỉ lệ bài báo trong cửa sổ |
| Mức độ tập trung địa lý | `geo_concentration` (chỉ số HHI) và bản đồ ô 1° |
| Phát hiện bùng nổ so với lịch sử | `burst_detection.py` |
| Chủ đề nào tăng mạnh nhất trong cửa sổ mới nhất? | `rising_topics()` |

### 6.1 Công thức phát hiện bùng nổ

Với đối tượng *s* trong cửa sổ *w* có N bài (hoặc N sự kiện, nếu đối tượng là quốc gia):

```
p     = số bài nhắc tới s / N                      tỉ lệ hiện tại
μ, σ  = trung bình, độ lệch chuẩn của p trong các cửa sổ trước
sàn   = sqrt( max(μ, 1/N) × (1 − μ) / N )          nhiễu ngẫu nhiên tối thiểu
z     = (p − μ) / max(σ, sàn)                      bất thường tới mức nào
lift  = (số bài + 1) / (μ × N + 1)                 gấp bao nhiêu lần bình thường
```

| | 15m | 1h | 24h |
|---|---|---|---|
| Lịch sử so sánh | 96 cửa sổ (1 ngày) | 168 (1 tuần) | 28 (4 tuần) |
| Lịch sử tối thiểu | 16 | 12 | 3 |
| Số bài tối thiểu | 5 | 10 | 30 |

**Là bùng nổ khi** đủ số bài, đủ lịch sử, **z ≥ 3** và **lift ≥ 3**.

- Dùng **tỉ lệ** thay vì số đếm, để giờ cao điểm nhiều tin không bị nhầm là bùng nổ.
- Cần **sàn nhiễu**, vì chủ đề hiếm có σ gần 0 và chỉ vài bài cũng cho z rất lớn.
- Cần cả **z và lift**: z cho biết có bất thường không, lift cho biết tăng có đáng kể không.

### 6.2 Chức năng bắt buộc

```sql
SELECT * FROM gdelt.rising_topics(granularity = '1h', n = 20);
```

Khi chạy live (`--follow`), job chỉ chấm lại những cửa sổ vừa có dữ liệu mới.

---

## 7. Giám sát và độ trễ

Độ trễ được đo trên từng micro-batch bằng ba mốc giờ thật:

```
vào Kafka (max_ingest_ts) ──► Spark bắt đầu xử lý batch (updated_at) ──► có trong ClickHouse (inserted_at)
```

| Loại | Live 2 giờ (L1): p50 / p95 | Replay nhanh 45× (T2), lúc ổn định |
|---|---|---|
| category | 67 / 80 s | 55 / 70 s |
| country | 68 / 73 s | 61 / 78 s |
| geo | 73 / 78 s | 61 / 87 s |
| topic | 78 / 108 s | 90 / 114 s |
| burst | 134 / 193 s | 121 / 204 s |

- Với Gold, phần lớn thời gian là `MERGE` vào Iceberg trên GCS. Bản chạy trên máy cá nhân
  nhanh hơn (p50 15–17 s) vì đĩa cục bộ và dữ liệu nhỏ.
- L1 chỉ có 6–7 batch mỗi loại Gold (burst 36), nên p95 là số tham khảo.
- Tính cả lượt T2, gồm hai lần executor hết bộ nhớ, p95 lên 390–1.086 s.

**Nguồn số liệu vận hành:** listener của Spark ghi tốc độ, thời gian trigger, lag và số dòng
state vào `stream_progress`; `kafka_lag.py` ghi tốc độ nạp và lag của ClickHouse vào
`kafka_offsets`. Tất cả hiện ở 4 panel cuối của dashboard.

---

## 8. Dung lượng và hiệu năng đã đo

| Đại lượng | 8 tuần lịch sử (9/12) | Sau replay + live (12/12) |
|---|---|---|
| Sự kiện | 7.140.847 (~128 nghìn/ngày) | 7.815.135 |
| Bài báo GKG | 7.855.564 (~140 nghìn/ngày) | 8.543.365 |
| Raw zone (nén) | 32,27 GB (~0,58 GB/ngày) | 35,13 GB |
| Lượt gán theme | 186 triệu | 203 triệu |
| Dòng topic trong ClickHouse | ~81 triệu | ~88 triệu |

GKG nở khoảng 3,1 lần khi giải nén, tức khoảng 100 GB văn bản đã được xử lý.

**Scale-out** (toàn bộ 7,1 triệu sự kiện; country + category + geo):

| Executor | Thời gian | Tăng tốc | Sự kiện/s |
|---|---|---|---|
| 1 | 68 phút | 1,0× | 1.742 |
| 2 | 38 phút | 1,8× | 3.145 |
| 4 | 27 phút | 2,56× | 4.460 |

Không tăng đúng 4 lần vì topic Events chỉ có 3 partition (tối đa 3 task đọc song song) và chi
phí cố định của mỗi batch (checkpoint, commit Iceberg) không chia nhỏ được.

**Kích thước batch** (2 executor; country + category): tốt nhất ở 500 nghìn bản ghi mỗi batch, đạt
4.162 sự kiện/s; 100 nghìn chỉ đạt 2.653, còn 2 triệu đạt 3.722.

---

## 9. Triển khai

Cùng một bộ code chạy ở ba nơi:

| Thành phần | Docker Compose (laptop) | k3d (K8s giả lập) | **GKE (bản chính)** |
|---|---|---|---|
| Kafka | 1 broker, RF 1 | 1 broker, RF 1 | **3 broker, RF 3, min ISR 2**, mỗi broker một node |
| Raw zone, Iceberg | LocalStack | LocalStack | **2 bucket GCS** (raw bật versioning) |
| Checkpoint | volume | PVC | **GCS** (`gs://…/checkpoints`) |
| Spark | 1 container | Job | **Job; pod là driver, tự tạo N pod executor** |
| Nạp live | tiến trình trên máy | Deployment | Deployment `ingest-follow` |
| ClickHouse, catalog | container | StatefulSet + PVC | StatefulSet + PVC |
| Grafana, đo lag | container / script | Deployment | Deployment |
| Xác thực | khóa thử nghiệm | khóa thử nghiệm | **Workload Identity, không dùng key** |

### 9.1 Cluster GKE

- **Máy:** 4 × `e2-standard-4` = 16 vCPU, 64 GB, vùng `us-central1-a`. GKE giữ lại một phần nên mỗi
  node còn khoảng 13 GiB dùng được. Loại `e2-standard-2` đã thử và không đủ chỗ cho Spark.
- **Ổ đĩa:** 3 × 80 GB (Kafka), 40 GB (ClickHouse), 2 GB (catalog).
- **Spark:** 2 executor mỗi job, mỗi executor 2 core. Pod executor 5 GiB; riêng job Gold live 6 GiB
  (3 GiB heap + 3 GiB ngoài heap), vì RocksDB cần chỗ cho page cache.
- **Chi phí:** khoảng 0,54 USD/giờ. `k8s/gke/pause.sh` đưa số node về 0 nhưng giữ ổ đĩa và bucket.

### 9.2 Bảo mật

Pod dùng service account của Kubernetes được gắn với service account của Google (Workload
Identity). Không có file key nào phải tạo hay cất giữ; tổ chức GCP cũng chặn việc tạo key.

### 9.3 Lệnh chính

| Việc | Lệnh |
|---|---|
| Bật / tắt cluster | `k8s/gke/resume.sh` / `k8s/gke/pause.sh` |
| Triển khai | `k8s/bin/deploy.sh` |
| Nạp lịch sử | `k8s/bin/ingest-job.sh -n backfill --start-date … --end-date … --skip-existing` |
| Xử lý theo đợt | `k8s/bin/pipeline.sh batch` |
| Chạy live | `k8s/bin/pipeline.sh live-start` / `live-stop` |
| Tạo báo cáo | `k8s/bin/reports.sh` |
| Thí nghiệm | `k8s/bin/exp-scaleout.sh`, `exp-fault.sh`, `exp-live.sh` |

---

## 10. Hạn chế đã biết

- **Topic Events chỉ có 3 partition**, giới hạn mức song song khi đọc.
- **Job bùng nổ chấm lại cả cửa sổ 24 giờ** mỗi khi có dữ liệu mới: trên GKE mất khoảng 62 s, dài
  hơn chu kỳ 20 s đã đặt.
- **State lớn cần nhiều bộ nhớ:** pod 5 GiB từng bị tắt vì hết bộ nhớ trong lúc replay.
- **Iceberg chưa dọn snapshot cũ**, nên các bảng tạm lớn dần. Cần chạy `expire_snapshots` định kỳ.
- **Topic changelog chưa bật compaction**, nên giữ cả các bản đã lỗi thời.
- **GKG có nhiễu:** tên người, tổ chức đôi khi bị ghép sai; thông cáo đăng lại ở nhiều báo làm
  phồng một số chủ đề. Điểm bùng nổ chưa xét số nguồn báo khác nhau.
- **ClickHouse và Postgres chỉ có một bản:** khi sập thì gián đoạn ngắn, dữ liệu còn trên ổ đĩa.
- **Chưa so sánh với Flink** (phần mở rộng của đề), mới có khung SQL.
- **LocalStack** (Compose, k3d) mất dữ liệu khi khởi động lại; GKE dùng GCS nên không bị.

---

## 11. Thuật ngữ

| Thuật ngữ | Nghĩa |
|---|---|
| Slot | Một mốc 15 phút của GDELT, ứng với một file Events và một file GKG |
| Backfill | Nạp dữ liệu quá khứ |
| Replay | Phát lại dữ liệu cũ theo nhịp, giả lập dữ liệu đang tới |
| Offset | Vị trí đã đọc tới trong một partition Kafka |
| Consumer lag | Số bản ghi trong Kafka chưa được xử lý |
| Micro-batch | Một đợt nhỏ dữ liệu mà Spark xử lý một lần |
| Checkpoint | Nơi Spark lưu offset và state để chạy tiếp sau sự cố |
| State | Kết quả dở dang của các cửa sổ chưa đóng |
| Watermark | Mốc để quyết định dữ liệu nào là đến quá muộn |
| Idempotent | Làm nhiều lần cho kết quả như làm một lần |
| Changelog | Dòng các lần cập nhật; bản mới nhất của mỗi khóa là giá trị hiện tại |
| RF / min ISR | Số bản sao của dữ liệu / số bản sao tối thiểu phải ghi xong |
| CAMEO | Bộ mã phân loại hành động trong Events (20 nhóm gốc) |
| HHI | Chỉ số tập trung; càng cao thì tin càng dồn vào ít quốc gia |
