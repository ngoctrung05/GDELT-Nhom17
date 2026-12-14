# Kịch bản thử nghiệm — Global News Event Stream Analytics with GDELT

[English](experiment_scenarios.md) | **Tiếng Việt**

Tài liệu này liệt kê mọi kịch bản thử nghiệm của hệ thống: mục tiêu, cách chạy,
chỉ số đo, tiêu chí đạt và trạng thái. Các kịch bản bám theo mục *System
Experiments* của đề bài (`docs/project_brief.md`): **throughput, kích thước cửa
sổ, scale-out, lỗi**, cộng thêm kiểm tra tính đúng đắn và chạy live.

**Môi trường:** GKE, 4 × e2-standard-4 (16 vCPU, 64 GB); Kafka 3 broker (KRaft,
RF 3, min ISR 2); Spark 3.5 Structured Streaming (driver chạy trong pod của Job,
executor 2 core / 3 GB heap + 2 GB off-heap); Iceberg trên GCS; ClickHouse;
Grafana. **Dữ liệu:** GDELT 2.0, 2024-01-01 → 2024-02-25 (8 tuần): 7.140.847
sự kiện, 7.855.564 bài GKG, raw zone 32,27 GB.

**Quy ước an toàn:** các thí nghiệm ghi vào bảng có hậu tố (`_scaleN`, `_fault`)
và topic `gdelt-aggregates-demo`, nên không làm thay đổi bảng chính và
dashboard. Kết quả nằm ở `docs/cluster/experiments/<loại>-<thời gian>/`.

## Tổng hợp

| ID | Kịch bản | Yêu cầu đề bài | Trạng thái | Kết quả chính |
|---|---|---|---|---|
| C1 | Đối soát Gold ↔ Silver (Events) | Tính đúng đắn | ✅ Đã chạy | 7.140.847 = 7.140.847 (9/12); sau replay + live: 7.815.135 = 7.815.135 (12/12), ở 15m/1h/24h; top-5 quốc gia EXACT |
| C2 | Đối soát topic & geo ↔ Silver | Tính đúng đắn | ✅ Đã chạy | 12/12: 8.543.365 bài, theme 203.148.053, person 27.997.479, org 20.451.964 — OK; geo 7.599.394 — OK |
| C3 | Tính lại điểm bùng nổ độc lập | Tính đúng đắn | ✅ Đã chạy | Spark = Python ở cả 3 độ chi tiết |
| C4 | Idempotency khi nạp/xử lý lại | Ngữ nghĩa xử lý | ✅ Đã chạy | Silver: 7.212 bản ghi nạp lại → `already_present`, 0 dòng trùng; GKG: 695 bản phát lại bị loại |
| S1 | Scale-out 1 → 2 → 4 executor | Scale-out | ✅ Đã chạy | 68 → 38 → 27 phút; tăng tốc 1,8× / 2,56× |
| T1 | Kích thước micro-batch | Throughput | ✅ Đã chạy | tối ưu ở 500k/batch: 4.162 sự kiện/s (100k: 2.653; 2M: 3.722) |
| T2 | Replay có nhịp + độ trễ (demo sự kiện nổi lên) | Throughput, deliverable demo | ✅ Đã chạy, đã quay | 192/192 slot ở nhịp 45×; E2E p50 55–121 s, p95 70–204 s trước sự cố bộ nhớ |
| W1 | Đánh đổi kích thước cửa sổ 15m / 1h / 24h | Window size | ✅ Đã chạy | state/dòng giảm 3–30× khi cửa sổ dài hơn; chấm cửa sổ mới nhất ≈ 2 phút ở cả 3 |
| W2 | Watermark và dữ liệu đến muộn | Stretch goal | ✅ Đã chạy (Compose) | `docs/streaming_report.md` |
| F1 | Giết executor | Failure | ✅ Đã chạy (×2) | job tự thay executor, hoàn thành |
| F2 | Giết driver (khôi phục từ checkpoint) | Failure | ✅ Đã chạy (×2) | khôi phục 155–159 s; replay 1 batch; đối soát EXACT |
| F3 | Giết một broker Kafka | Failure | ✅ Đã chạy (×2) | job không lỗi, không mất dữ liệu |
| F4 | Sự cố tầng phục vụ (ClickHouse) | Failure | ✅ Đã chạy, đã quay | truy vấn lại được sau 28 s; 566.867 dòng trước = sau |
| L1 | Chạy live với GDELT thật | Throughput/độ trễ | ✅ Đã chạy (2 giờ) | E2E p50 67–134 s, p95 73–193 s; lag tối đa 0 |

---

## 1. Tính đúng đắn (C)

### C1 — Đối soát Gold ↔ Silver (Events)

- **Mục tiêu:** chứng minh pipeline streaming không mất và không nhân đôi sự kiện.
- **Giả thuyết:** với mỗi độ chi tiết, Σ `event_count` của các cửa sổ Gold = số
  sự kiện trong Silver; top quốc gia và phân bố loại CAMEO trùng với GROUP BY
  batch trên Silver.
- **Cách chạy:** `k8s/bin/reports.sh gold` (`src/streaming/validate_gold.py`).
- **Tiêu chí đạt:** mọi dòng `OK`, `EXACT`, `MATCHES`.
- **Kết quả:** đạt — [`gold_validation.vi.md`](cluster/gold_validation.vi.md): 7.815.135 =
  7.815.135 sau replay, hai lần executor OOM, F4 và L1.
- **Lưu ý:** báo cáo tạo ngay sau L1 từng ghi MISMATCH vì slot 07:45 UTC tới đúng lúc Gold
  đang dừng: Silver đã có, Gold chưa. Phần thiếu đúng bằng slot đó (634 sự kiện, 570 bài).
  Khởi động lại Gold, nó đọc tiếp từ checkpoint và đối soát khớp, không cần nạp lại gì.

### C2 — Đối soát topic & geo

- **Mục tiêu:** kiểm tra query topic (GKG explode + khử trùng trong watermark) và
  query geo cell.
- **Cách chạy:** `k8s/bin/reports.sh analytics` (`src/analytics/validate_w6.py`).
- **Tiêu chí đạt:** tổng bài, tổng lượt gán theme/person/organization và tổng sự
  kiện có tọa độ khớp Silver ở cả 3 độ chi tiết.
- **Kết quả:** đạt — [`analytics_report.vi.md`](cluster/analytics_report.vi.md).
  Lần chạy đầu lệch 693 theme do Silver giữ bản *cuối* còn Gold giữ bản *đầu*
  khi GDELT phát lại cùng `gkgrecordid`; sau khi thống nhất quy tắc "bản đầu
  thắng" thì khớp tuyệt đối.

### C3 — Tính lại điểm bùng nổ

- **Mục tiêu:** kiểm tra cài đặt z-score bằng RANGE window frame của Spark.
- **Cách chạy:** nằm trong `reports.sh analytics`: lấy dòng có z cao nhất mỗi độ
  chi tiết, tính lại baseline/z bằng Python thuần.
- **Tiêu chí đạt:** base windows, tỷ trọng baseline và z trùng (sai số làm tròn).
- **Kết quả:** đạt (ví dụ 1h: `carl weathers`, z = 271,985 ở cả hai).

### C4 — Idempotency

- **Mục tiêu:** nạp lại hoặc xử lý lại không tạo bản ghi trùng.
- **Bằng chứng:** Silver build sau backfill báo `already_present=7212` (các slot
  mẫu đã nạp trước đó), báo cáo chất lượng dữ liệu có `Duplicate key rows = 0`;
  GKG Silver loại 695 bản phát lại (7.855.564 mới). Gold dùng `MERGE` theo khóa
  cửa sổ → chạy lại batch ghi đè cùng giá trị.

## 2. Scale-out (S)

### S1 — Cùng khối lượng, 1 / 2 / 4 executor

- **Mục tiêu:** đo khả năng mở rộng ngang của Spark Structured Streaming.
- **Thiết lập:** toàn bộ backlog Kafka (7.140.847 sự kiện), 3 query Events
  (country, category, geo), `maxOffsetsPerTrigger=500000`, checkpoint mới mỗi
  lần, bảng `_scale1/2/4`.
- **Cách chạy:**
  ```bash
  nohup bash -c 'ONLY=country,category,geo k8s/bin/exp-scaleout.sh; k8s/gke/pause.sh' > ~/scaleout.log 2>&1 &
  ```
- **Chỉ số:** thời gian wall, thời gian xử lý (tổng thời gian micro-batch), tăng
  tốc, sự kiện/giây.
- **Kết quả:** [`results.vi.md`](cluster/experiments/scaleout-20261209-1551/results.vi.md)

  | Executor | Xử lý (s) | Tăng tốc | Sự kiện/s | Hiệu suất |
  |---|---|---|---|---|
  | 1 | 4098 | 1,0× | 1.742 | 100 % |
  | 2 | 2270 | 1,8× | 3.145 | 90 % |
  | 4 | 1601 | 2,56× | 4.460 | 64 % |

- **Phân tích:** gần tuyến tính từ 1 lên 2; giảm dần khi lên 4 vì (1) topic
  `gdelt-events-raw` chỉ có 3 partition nên bước đọc tối đa 3 task song song;
  (2) chi phí cố định mỗi micro-batch (lập kế hoạch ở driver, ghi checkpoint lên
  GCS, commit Iceberg MERGE) không chia được — định luật Amdahl; (3) executor
  dùng chung node với Kafka/ClickHouse/catalog.
- **Ngoài phạm vi:** query topic (GKG) bị loại vì mất nhiều giờ mỗi lần chạy với
  1 executor; ghi rõ trong báo cáo.

## 3. Throughput (T)

### T1 — Kích thước micro-batch

- **Mục tiêu:** đánh đổi giữa kích thước batch, thông lượng và độ trễ mỗi batch.
- **Giả thuyết:** batch lớn hơn → thông lượng cao hơn (khấu hao chi phí cố định)
  nhưng mỗi batch lâu hơn (độ trễ cao hơn).
- **Cách chạy** (2 executor, 2 query Events cho nhanh; ≈ 1–1,5 giờ tổng):
  ```bash
  nohup bash -c 'for cap in 100000 500000 2000000; do
      EXECUTORS_LIST="2" ONLY=country,category MAX_PER_TRIGGER=$cap k8s/bin/exp-scaleout.sh
    done; k8s/gke/pause.sh' > ~/batchsize.log 2>&1 &
  ```
- **Chỉ số:** sự kiện/s, số batch, thời gian trigger p50/p95 (từ
  `gdelt.stream_progress`, query `gdelt-gold-country_scale2`).
- **Tiêu chí đạt:** có 3 điểm đo, xu hướng được giải thích.
- **Kết quả** (`scaleout-20261210-0115`, `-0202`, `-0233`; 7.140.847 sự kiện, 2 executor):

  | Batch | Số batch | Xử lý (s) | Sự kiện/s | Trigger p50 (s) | Trigger p95 (s) |
  |---|---|---|---|---|---|
  | 100.000 | 73 | 2692 | 2.653 | 36,8 | 49,9 |
  | 500.000 | 16 | 1716 | **4.162** | 115,7 | 147,2 |
  | 2.000.000 | 5 | 1919 | 3.722 | 516,2 | 559,3 |

- **Phân tích:** từ 100k lên 500k thông lượng tăng 57 % vì chi phí cố định mỗi
  batch (checkpoint GCS, commit Iceberg, lập kế hoạch) được chia cho nhiều sự
  kiện hơn; lên 2M thì *giảm* 11 % (áp lực bộ nhớ/GC và shuffle lớn trên 2
  executor) trong khi mỗi batch kéo dài gần 9 phút — tức độ trễ tăng ≈ 4,5×.
  Điểm cân bằng là 500k (giá trị mặc định của pipeline).

### T2 — Replay có nhịp + độ trễ đầu-cuối (demo "sự kiện nổi lên")

- **Mục tiêu:** deliverable của đề bài — *một sự kiện nổi lên hiển thị trên
  dashboard trong lúc replay*; đo Kafka lag, dòng/s và độ trễ đầu-cuối khi đầu
  vào đến liên tục.
- **Điều kiện:** chạy **trước L1** (dữ liệu live 2026 đẩy watermark qua 2024, mọi
  dữ liệu 2024 replay sau đó bị bỏ vì đến muộn). Ngày replay phải **chưa có**
  trong pipeline: 2024-02-26 → 2024-02-27.
- **Cách chạy** (≈ 1 giờ cho 2 ngày tin):
  ```bash
  k8s/bin/pipeline.sh live-start --no-follow        # Gold + bursts chạy liên tục
  k8s/bin/ingest-job.sh -d -n demo --start-date 2024-02-26 --end-date 2024-02-27 \
      --slot-seconds 20 --skip-existing             # 1 slot 15 phút mỗi 20 giây = 45×
  k8s/bin/port-forward.sh                           # Grafana: 2024-02-25 → 2024-02-28, refresh 30 s
  # khi job demo xong:
  k8s/bin/pipeline.sh live-stop
  k8s/bin/reports.sh analytics
  ```
- **Chỉ số:** độ trễ E2E p50/p95 theo loại tổng hợp (publish Kafka → có trong
  ClickHouse), tách publish→commit Spark và commit→ClickHouse; Kafka lag tối đa;
  dòng/s; ảnh chụp bảng *Rising topics* thay đổi theo thời gian.
- **Tiêu chí đạt:** lag không tăng mãi (pipeline theo kịp nhịp 45×); độ trễ E2E
  ở mức vài chục giây đến vài phút; ít nhất một bùng nổ xuất hiện trên dashboard
  trong lúc replay; `reports.sh` sau đó vẫn đối soát OK.
- **Kết quả** (12/12/2026, 10:32–11:36 giờ VN;
  [`replay-20261212-1032`](cluster/experiments/replay-20261212-1032/)): 192/192 file mỗi
  nguồn, 308.486 sự kiện + 335.974 bài báo (80 + 88 bản ghi/s vào Kafka). Mọi bảng tổng
  hợp tới cửa sổ 2024-02-27 23:45 lúc 11:49, khoảng 13 phút sau khi replay kết thúc.

  | Độ trễ E2E (s) | Trước sự cố bộ nhớ: p50 / p95 | Cả lượt chạy: p50 / p95 |
  |---|---|---|
  | category | 55,0 / 70,2 | 65,3 / 390,0 |
  | country | 61,4 / 78,2 | 67,4 / 435,5 |
  | geo | 61,4 / 87,1 | 71,5 / 442,7 |
  | topic | 89,7 / 114,3 | 104,3 / 1085,5 |
  | burst | 121,1 / 203,5 | 186,6 / 880,9 |

- **Sự cố gặp phải:** executor bị OOMKilled hai lần (10:50 và 11:27) với pod 5 GiB: thiếu
  page cache nên RocksDB đọc lại đĩa liên tục. Spark tự khôi phục từ checkpoint; sau khi
  tăng pod lên 6 GiB (`GOLD_EXECUTOR_MEMORY_OVERHEAD=3g`) thì không lặp lại trong phần
  replay còn lại và L1. Cột "cả lượt chạy" gồm cả hai sự cố, các lần khởi động lại và F4.
- **Demo:** video có một sự kiện nổi lên thật: `mahmoud abbas`, `palestinian authority`,
  `mohammed shtayyeh` (lift 12–14) trong ngày thủ tướng Palestine từ chức, 26/02/2024.

## 4. Kích thước cửa sổ (W)

### W1 — Đánh đổi 15m / 1h / 24h

- **Mục tiêu:** định lượng đánh đổi độ trễ phát hiện / tài nguyên / độ nhạy giữa
  các kích thước cửa sổ.
- **Số liệu đã có** (từ các báo cáo):

  | | 15m | 1h | 24h |
  |---|---|---|---|
  | Số cửa sổ quốc gia (Gold) | 380.683 | 168.197 | 12.483 |
  | Số dòng topic (ClickHouse) | 40,4 triệu | 27,6 triệu | 12,9 triệu |
  | Dòng được chấm điểm bùng nổ | 8,85 triệu | 5,34 triệu | 2,55 triệu |
  | Số bùng nổ | 630.839 | 343.116 | 80.477 |
  | Độ trễ phát hiện tối thiểu (cửa sổ phải đóng) | 15 phút | 1 giờ | 24 giờ |

- **Đã đo:** thời gian chấm điểm cửa sổ mới nhất của từng độ chi tiết — chi
  phí mỗi lần cập nhật khi chạy live (wall của Job, gồm ≈ 30–40 s khởi động
  Spark): **15m 114 s, 1h 115 s, 24h 127 s**. Chi phí gần như không đổi: phần
  lớn là khởi động và đọc bảng Gold, còn tính baseline cho một cửa sổ rẻ; cửa sổ
  24h nhỉnh hơn vì mỗi cửa sổ có nhiều đối tượng hơn (~19k). Lệnh đã dùng:
  ```bash
  for g in 15m 1h 24h; do
    k8s/bin/spark-job.sh -n burst-$g analytics/burst_detection.py --latest --granularities $g
    kubectl -n gdelt get job burst-$g -o jsonpath='{.status.startTime} {.status.completionTime}{"\n"}'
  done
  ```
  Kèm theo trong T2/L1: thời gian trigger của job burst `--follow` (chấm lại cửa
  sổ 24h chiếm phần lớn).
- **Phân tích cần nêu:** cửa sổ ngắn phát hiện nhanh nhưng nhiễu hơn (nhiều bùng
  nổ, baseline ngắn) và tốn state/dòng hơn; cửa sổ dài ổn định hơn nhưng trễ.

### W2 — Watermark và dữ liệu muộn (đã chạy trên Compose)

- Watermark 48 giờ (mặc định) so với 15 phút trên replay một lần: 0,0 % dữ liệu
  bị bỏ vì `availableNow` không đẩy watermark giữa các batch; mất dữ liệu do
  watermark chỉ xảy ra ở chế độ trigger liên tục. Chi tiết:
  `docs/streaming_report.md`.

## 5. Lỗi và khôi phục (F)

Ngữ nghĩa kỳ vọng: nguồn Kafka + checkpoint Spark cho **at-least-once** (batch
đang chạy dở được chạy lại với cùng offset); sink idempotent (`MERGE` theo khóa
cửa sổ, `ReplacingMergeTree`) làm kết quả lưu trữ **tương đương exactly-once**.

### F1, F2, F3 — Giết executor, driver, broker (một lần chạy)

- **Thiết lập:** job Gold (country + category) với 2 executor,
  `maxOffsetsPerTrigger=50000` (nhiều batch nhỏ để kéo dài vài phút), bảng
  `_fault`, Job `backoffLimit=3`.
- **Kịch bản tấn công:** sau 60 s giết một pod executor (F1); sau 90 s giết pod
  driver (F2) — Job tạo driver mới, khôi phục từ checkpoint trên GCS; với
  `KILL_BROKER=1` giết broker `kafka-1` (F3) — partition chuyển sang replica
  đồng bộ.
- **Cách chạy** (job xử lý lại toàn bộ 7,1 triệu sự kiện; với batch 200.000 ≈
  36 batch, ≈ 35–45 phút mỗi lần; nên chạy 2 lần để có khoảng giá trị):
  ```bash
  KILL_BROKER=1 MAX_PER_TRIGGER=200000 k8s/bin/exp-fault.sh
  ```
  Mặc định 50.000 sẽ tạo ≈ 143 batch (≈ 1 giờ+) vì chi phí cố định mỗi batch.
- **Chỉ số:** thời gian khôi phục (từ lúc giết driver đến batch commit đầu tiên
  của driver mới); dòng `[gold:resume] … replay=N` (batch được chạy lại); các
  batch quanh thời điểm giết (`gdelt.stream_progress`); đối soát sau sự cố.
- **Tiêu chí đạt:** job hoàn thành; có bằng chứng replay (at-least-once); đối
  soát `_fault` ↔ Silver vẫn OK/EXACT (không mất, không trùng); broker bị giết
  không làm job lỗi (min ISR 2 vẫn đủ).
- **Kết quả** (`fault-20261209-2349`, `fault-20261210-0032`, có `.vi.md`):

  | Lần | Giết driver → batch đầu tiên commit | Checkpoint driver mới thấy | Đối soát |
  |---|---|---|---|
  | 1 | 158,8 s | `last_planned=3 last_committed=2 replay=3` | 7.140.847 — OK, EXACT, MATCHES |
  | 2 | 155,2 s | `last_planned=2 last_committed=1 replay=2` | 7.140.847 — OK, EXACT, MATCHES |

  Phân rã lần 1 (log driver 2): pod mới + JVM ≈ 15 s → executor đăng ký lại
  ≈ 13 s → khôi phục checkpoint và chạy lại batch 3 (600k dòng sau khi nhân 3
  độ chi tiết) 107 s, trong lúc broker `kafka-1` bị giết. Batch thường mất
  57–94 s, nên phần lớn "thời gian khôi phục" là chạy lại batch dở dang —
  batch nhỏ hơn thì khôi phục nhanh hơn (đánh đổi với T1).
- **Ngữ nghĩa quan sát được:** at-least-once ở tầng xử lý (batch 3 được lập kế
  hoạch nhưng chưa commit → chạy lại với cùng offset), exactly-once *về kết quả*
  ở tầng lưu trữ (MERGE idempotent → đối soát vẫn khớp tuyệt đối). Mất broker
  không làm job lỗi: RF 3, min ISR 2 vẫn được thỏa.

### F4 — Sự cố tầng phục vụ (ClickHouse)

- **Mục tiêu:** tầng phục vụ mất rồi phục hồi không làm mất dữ liệu tổng hợp.
- **Cách chạy** (trong lúc T2 hoặc L1 đang chạy):
  ```bash
  k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg FINAL"
  kubectl -n gdelt delete pod clickhouse-0
  kubectl -n gdelt get pod clickhouse-0 -w           # chờ Running
  k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg FINAL"
  ```
- **Chỉ số:** thời gian ClickHouse ngừng phục vụ; lag của consumer group
  `clickhouse-gold` tăng rồi về 0 (`gdelt.kafka_offsets`); Grafana trống rồi có
  lại dữ liệu.
- **Tiêu chí đạt:** sau khi phục hồi, số dòng bằng Iceberg Gold
  (`reports.sh analytics`, bảng *Serving layer*): Kafka engine đọc tiếp từ offset
  đã commit.
- **Kết quả** (12/12/2026, xóa pod lúc 10:52:10 giờ VN, trong lúc T2): pod mới Ready sau
  **23 s**, truy vấn lại được sau **28 s**; số dòng `gold_country_agg` trước 566.867 =
  sau 566.867, hai phút sau 568.320 (tiếp tục nhận dữ liệu mới).
- **Giới hạn của phép đo:** Gold vừa mất executor ngay trước đó nên gần như không ghi vào
  Kafka trong lúc ClickHouse sập. Thí nghiệm chứng minh dữ liệu còn nguyên và tự nhận
  tiếp, chưa đo được việc đuổi kịp một lượng tồn lớn.

## 6. Live (L)

### L1 — GDELT thời gian thực

- **Điều kiện:** chạy **sau cùng** — sau T2 và mọi thí nghiệm dùng dữ liệu 2024.
- **Cách chạy** (1–2 giờ trở lên):
  ```bash
  k8s/bin/pipeline.sh live-start --no-follow
  nohup k8s/bin/exp-live.sh --minutes 120 > docs/cluster/.l1.log 2>&1 &
  # nạp 3 ngày gần nhất làm baseline → bật follower → đo → dừng → báo cáo → tắt cluster
  # Grafana: Last 24 hours, độ chi tiết 15m/1h
  ```
- **Chỉ số:** độ trễ E2E (slot GDELT xuất hiện → có trên ClickHouse), Kafka lag,
  thời gian trigger.
- **Lưu ý:** baseline bùng nổ cần ít nhất 16 cửa sổ 15m, 12 cửa sổ 1h và 3 cửa sổ 24h có
  dữ liệu, nên `exp-live.sh` nạp các ngày gần nhất trước khi đo.
- **Kết quả** (12/12/2026, 12:34–14:35 giờ VN;
  [`live-20261212-1234`](cluster/experiments/live-20261212-1234/)), đo từ lúc vào Kafka
  tới lúc có trong ClickHouse:

  | Loại | Số batch | p50 (s) | p95 (s) | Lớn nhất (s) |
  |---|---|---|---|---|
  | category | 6 | 67,2 | 79,7 | 81,6 |
  | country | 6 | 68,3 | 72,9 | 73,0 |
  | geo | 6 | 72,7 | 78,4 | 78,4 |
  | topic | 7 | 78,2 | 107,9 | 116,5 |
  | burst | 36 | 133,7 | 192,9 | 204,6 |

- **Phân tích:** GDELT ra file 15 phút một lần, mỗi file được xử lý xong trong 1–2 phút và
  Kafka lag tối đa bằng 0, nên pipeline theo kịp. Với Gold, phần lớn thời gian (59–70 s) là
  Iceberg MERGE + ghi checkpoint lên GCS. Mẫu Gold nhỏ (6–7 batch) nên p95 chỉ để tham khảo.
- **Lỗi phát hiện được:** script nạp lịch sử hỏi cả slot chưa phát hành, CDN của GDELT nhớ
  lỗi 404 trong 1 giờ nên follower bỏ lỡ các slot 05:30–06:00 UTC. Script đã sửa (không hỏi
  slot tương lai); lần chạy `exp-live.sh` sau sẽ nạp bù.

---

## Thứ tự chạy đề xuất

| Ngày | Kịch bản | Thời gian |
|---|---|---|
| Đêm thứ Tư | F1–F3 (2 lần), T1, W1 (chạy nền) — ✅ xong | ≈ 3,5 giờ |
| Thứ Bảy 12/12 | T2 + F4 trong lúc replay (quay màn hình), L1, `reports.sh` cuối — ✅ xong | ≈ 4,5 giờ |

Nhớ `k8s/gke/pause.sh` sau mỗi buổi (≈ 0,54 USD/giờ khi cluster chạy).
