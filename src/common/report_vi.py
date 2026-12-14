#!/usr/bin/env python3
"""Vietnamese copies of the generated evidence reports (<name>.vi.md).

The reports are regenerated from cluster data, so the translation is a
phrase table applied to the fresh English file: prose, headings and table
headers are replaced, numbers/tables/code stay as generated. A phrase that
no longer occurs is reported (the English generator changed — update the
table), and the untranslated text simply stays English.

    python3 src/common/report_vi.py docs/cluster/*.md     # stdlib only
"""
import re
import sys
from pathlib import Path

# (english, vietnamese) — applied longest first, so a paragraph wins over a
# phrase it contains.
COMMON = [
    ("Granularity", "Độ chi tiết"),
    ("| Check |", "| Kiểm tra |"),
    ("| Windows |", "| Số cửa sổ |"),
    ("| Rank |", "| Hạng |"),
    ("| Flag | Rows |", "| Cờ | Số dòng |"),
    ("| Code | Rows |", "| Mã | Số dòng |"),
    ("| Metric | Value |", "| Chỉ số | Giá trị |"),
    ("| FAILED |", "| THẤT BẠI |"),
]

GOLD = [
    ("### Gold <-> Silver reconciliation (lossless replay expected)",
     "### Đối soát Gold <-> Silver (kỳ vọng replay không mất dữ liệu)"),
    ("Ground truth: Silver holds", "Chuẩn đối chiếu: Silver có"),
    (" rows / ", " dòng / "),
    (" distinct events.", " sự kiện phân biệt."),
    ("| Sum event_count | Sum distinct |", "| Tổng event_count | Tổng distinct |"),
    ("| First window | Last end |", "| Cửa sổ đầu | Kết thúc cuối |"),
    ("### Content equality vs Silver batch GROUP BYs",
     "### So khớp nội dung với GROUP BY batch trên Silver"),
    ("| Gold top-5 countries (24h windows summed) | Silver top-5 |",
     "| Top-5 quốc gia Gold (cộng các cửa sổ 24h) | Top-5 Silver |"),
    ("Top-5 country totals agree: EXACT", "Tổng top-5 quốc gia khớp: EXACT (chính xác tuyệt đối)"),
    ("Category distribution across 24h windows:", "Phân bố danh mục trên các cửa sổ 24h:"),
    ("roots) — MATCHES Silver", "nhóm gốc) — KHỚP với Silver"),
    ("Top-5 country totals agree: MISMATCH (see rows above)",
     "Tổng top-5 quốc gia khớp: MISMATCH (không khớp, xem các dòng trên)"),
    ("roots) — DOES NOT MATCH Silver", "nhóm gốc) — KHÔNG KHỚP với Silver"),
]

DQ = [
    ("# Data Quality Report — Raw + Silver (Weeks 4–6)",
     "# Báo cáo chất lượng dữ liệu — Raw + Silver (Tuần 4–6)"),
    ("**Generated:**", "**Thời điểm tạo:**"),
    ("**Pipeline:**", "**Luồng xử lý:**"),
    ("Regenerate:", "Tạo lại:"),
    ("## Design decisions recorded here", "## Các quyết định thiết kế"),
    ("""- **Source is GDELT 2.0 Events** (61 columns, one export every 15 minutes
  under `gdeltv2/`), not the GDELT 1.0 daily files under `events/` that W3–W5
  first ingested by mistake (58 columns, date-only `dateadded`).""",
     """- **Nguồn là GDELT 2.0 Events** (61 cột, mỗi 15 phút một file dưới
  `gdeltv2/`), không phải file GDELT 1.0 theo ngày dưới `events/` mà tuần 3–5
  từng nạp nhầm (58 cột, `dateadded` chỉ có ngày)."""),
    ("""- **Raw zone is immutable and write-once.** Files are archived at
  `gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip` with `sha256` +
  source URL in object metadata; re-ingesting a slot never overwrites (bucket versioning is
  the safety net). The ingestion path is *archive to raw first, then produce to
  Kafka*, so no downstream row can exist without its raw origin.""",
     """- **Raw zone bất biến, chỉ ghi một lần.** File được lưu tại
  `gdelt/v2/events/YYYY/MM/DD/YYYYMMDDHHMMSS.export.CSV.zip` kèm `sha256` và
  URL nguồn trong metadata; nạp lại một slot không bao giờ ghi đè (bucket
  versioning là lớp an toàn). Luồng nạp là *lưu vào raw trước, rồi mới đẩy vào
  Kafka*, nên không có dòng dữ liệu phía sau nào thiếu file gốc."""),
    ("""- **Object store is LocalStack (S3 API), not MinIO.** MinIO ended public
  distribution in 2025 (Docker Hub/ghcr images and dl.min.io binaries return
  404/410), which breaks the course requirement for reproducible builds. The
  brief allows justified equivalents; every client here reaches storage purely
  through the S3 API with `S3_ENDPOINT_URL`, so pointing at MinIO/S3-native in
  the K8s migration is a config change, not a code change.""",
     """- **Object store cục bộ là LocalStack (S3 API), không phải MinIO.** MinIO
  ngừng phát hành công khai năm 2025 (image Docker Hub/ghcr và binary dl.min.io
  trả về 404/410), vi phạm yêu cầu build tái lập được. Đề bài cho phép thay thế
  có lý do; mọi client chỉ truy cập storage qua S3 API (`S3_ENDPOINT_URL`) hoặc
  GCS (`RAW_STORE=gcs`), nên đổi nơi lưu trữ — như Google Cloud Storage trên
  GKE — chỉ là đổi cấu hình, không đổi code."""),
    ("""- **Silver keeps flagged rows with `dq_flags`/`is_valid` columns** instead of
  dropping or quarantining, so validation is measurable and reversible.""",
     """- **Silver giữ lại các dòng bị gắn cờ** (cột `dq_flags`/`is_valid`) thay vì
  xóa hay cách ly, nên việc kiểm định đo được và đảo ngược được."""),
    ("""- **Dedup is idempotent by construction**: micro-batch `row_number()` plus
  Iceberg `MERGE INTO` on `(globaleventid, event_date)`; replaying ingestion
  (a W9 feature) cannot duplicate Silver rows.""",
     """- **Khử trùng lặp idempotent theo thiết kế**: `row_number()` trong từng
  micro-batch cộng Iceberg `MERGE INTO` trên `(globaleventid, event_date)`;
  replay dữ liệu (tính năng tuần 9) không thể nhân đôi dòng Silver."""),
    ("""- **Event time semantics**: `event_time` = `dateadded` (YYYYMMDDHHMMSS UTC,
  the 15-minute slot in which GDELT first saw the event in the news) — the
  axis for news-attention windows and burst detection. `sqldate` is the day
  the event occurred (day resolution) and is kept as `occurred_date`.
  `fractiondate` is GDELT's decimal-year approximation
  `year + ((month-1)*30 + day)/365` (4 decimals) of `sqldate` — NOT a time of
  day (verified on real exports: 20240102 -> 2024.0055, 20231226 ->
  2023.9753); it is only a consistency check (`fractiondate_mismatch`).""",
     """- **Ngữ nghĩa thời gian sự kiện**: `event_time` = `dateadded` (YYYYMMDDHHMMSS
  UTC, slot 15 phút mà GDELT lần đầu thấy sự kiện trên báo chí) — trục thời gian
  cho các cửa sổ "mức độ chú ý của báo chí" và phát hiện bùng nổ. `sqldate` là
  ngày sự kiện xảy ra (độ phân giải ngày), lưu thành `occurred_date`.
  `fractiondate` là xấp xỉ năm thập phân của GDELT
  `year + ((month-1)*30 + day)/365` (4 chữ số) của `sqldate` — KHÔNG phải giờ
  trong ngày (đã kiểm trên file thật: 20240102 -> 2024.0055, 20231226 ->
  2023.9753); chỉ dùng để kiểm tra nhất quán (`fractiondate_mismatch`)."""),
    ("""- **Country codes**: actor codes validate against ISO 3166-1 alpha-3 plus
  GDELT's historic/regional actor codes (alliances, continental bodies, sea
  regions — e.g. `EUR`, `ASEAN`→`SEA`, `NATO`→`WST`); geo codes against the
  FIPS-style alpha-2 dictionary including non-state designations (`GZ`, `WE`,
  `KV`) and seas (`OS`, `OC`). Allow-list entries were added from the previous
  report's "unknown" listings, each verified against the row's own
  name/fullname columns; remaining unknowns are flagged and listed below.""",
     """- **Mã quốc gia**: mã actor được kiểm theo ISO 3166-1 alpha-3 cộng các mã
  lịch sử/khu vực của GDELT (liên minh, tổ chức châu lục, vùng biển — ví dụ
  `EUR`, `ASEAN`→`SEA`, `NATO`→`WST`); mã địa lý theo từ điển alpha-2 kiểu FIPS,
  gồm cả vùng phi quốc gia (`GZ`, `WE`, `KV`) và biển (`OS`, `OC`). Các mã được
  bổ sung vào allow-list từ danh sách "unknown" của báo cáo trước, mỗi mã đều
  được đối chiếu với cột name/fullname của chính dòng đó; mã còn lại vẫn bị gắn
  cờ và liệt kê bên dưới."""),
    ("""- **GKG (W6) is one row per news article**, not per event: 27 columns in the
  raw zone (`gdelt/v2/gkg/…`), a slim 10-field projection on Kafka (the GCAM
  block alone is ~8.8 KB/row). Silver splits the V1 `themes`/`persons`/
  `organizations` lists into arrays (already one entry per article), parses
  V1 locations into structs and V2Tone into numbers. Hard flags:
  `missing_pub_time`, `pub_time_not_slot`, `out_of_range_tone`,
  `missing_document_url`; `no_themes` (~12% of articles) is informational.""",
     """- **GKG (tuần 6) là một dòng mỗi bài báo**, không phải mỗi sự kiện: 27 cột
  trong raw zone (`gdelt/v2/gkg/…`), bản rút gọn 10 trường trên Kafka (riêng
  khối GCAM đã ~8,8 KB/dòng). Silver tách danh sách V1 `themes`/`persons`/
  `organizations` thành mảng (mỗi mục một lần mỗi bài), parse V1 locations
  thành struct và V2Tone thành số. Cờ nghiêm trọng: `missing_pub_time`,
  `pub_time_not_slot`, `out_of_range_tone`, `missing_document_url`;
  `no_themes` (~12% bài) chỉ mang tính thông tin."""),
    ("""- **Event codes** accept GDELT's 3-digit CAMEO roots and the 4-digit extended
  codes introduced in 2023+ files (first two digits match `eventrootcode`).""",
     """- **Mã sự kiện** chấp nhận mã gốc CAMEO 3 chữ số của GDELT và mã mở rộng 4
  chữ số xuất hiện từ các file 2023+ (hai chữ số đầu khớp `eventrootcode`)."""),
    ("GDELT 2.0 15-minute files stored verbatim (immutable, write-once; bucket versioning enabled so a mistaken overwrite is recoverable): Events exports under `gdelt/v2/events/` and Global Knowledge Graph files under `gdelt/v2/gkg/`. Objects are keyed by the 15-min slot (`source_file` in the Kafka envelope), which the Silver tables materialize as the `raw_s3_key` lineage column — every Silver row names the exact raw file it came from.",
     "File 15 phút của GDELT 2.0 được lưu nguyên vẹn (bất biến, chỉ ghi một lần; bật bucket versioning để khôi phục nếu lỡ ghi đè): file export Events dưới `gdelt/v2/events/` và file Global Knowledge Graph dưới `gdelt/v2/gkg/`. Object được đặt khóa theo slot 15 phút (`source_file` trong envelope Kafka), và bảng Silver lưu nó thành cột truy vết nguồn gốc `raw_s3_key` — mỗi dòng Silver chỉ rõ file raw mà nó sinh ra."),
    ("| UTC day | Files | Bytes |", "| Ngày UTC | Số file | Byte |"),
    ("First 3 object(s) with metadata:", "3 object đầu tiên kèm metadata:"),
    ("| Object | Size | sha256 (16) | Source URL | Archived at | Version |",
     "| Object | Kích thước | sha256 (16) | URL nguồn | Thời điểm lưu | Phiên bản |"),
    (" archived file(s), ", " file đã lưu, "),
    ("**Raw zone total: ", "**Tổng raw zone: "),
    (" object(s), ", " object, "),
    ("## Silver layer — ", "## Tầng Silver — "),
    ("### Row counts and identity", "### Số dòng và định danh"),
    ("| Rows (Silver) |", "| Số dòng (Silver) |"),
    ("| Duplicate key rows |", "| Dòng trùng khóa |"),
    ("| Fully valid rows (`is_valid`) |", "| Dòng hợp lệ hoàn toàn (`is_valid`) |"),
    ("Deduplication contract: `MERGE INTO` on `(globaleventid, event_date)` makes the Silver build idempotent — re-ingesting the same GDELT day to Kafka and re-running the builder leaves Silver unchanged. A non-zero duplicate count indicates a bug or an out-of-contract write.",
     "Cam kết khử trùng lặp: `MERGE INTO` trên `(globaleventid, event_date)` làm việc build Silver idempotent — nạp lại cùng một ngày GDELT vào Kafka và chạy lại builder không làm Silver thay đổi. Số dòng trùng khác 0 nghĩa là có lỗi hoặc có ghi ngoài cam kết."),
    ("### Validation rules (dq_flags)", "### Quy tắc kiểm định (dq_flags)"),
    ("Rows are flagged, never dropped. Flag totals:", "Dòng lỗi chỉ bị gắn cờ, không bao giờ bị xóa. Tổng theo cờ:"),
    ("#### Timestamp checks", "#### Kiểm tra mốc thời gian"),
    ("| Check | Rows |", "| Kiểm tra | Số dòng |"),
    ("| event_time unparseable (`missing_event_time`) |", "| event_time không parse được (`missing_event_time`) |"),
    ("| sqldate invalid |", "| sqldate không hợp lệ |"),
    ("| fractiondate != GDELT decimal-year of sqldate |", "| fractiondate != năm thập phân GDELT của sqldate |"),
    ("| sqldate after dateadded (future event date) |", "| sqldate sau dateadded (ngày sự kiện ở tương lai) |"),
    ("| Distinct publication dates (event_date) |", "| Số ngày đăng bài phân biệt (event_date) |"),
    ("| Distinct 15-min publication slots |", "| Số slot 15 phút phân biệt |"),
    ("| Distinct occurred dates (sqldate) |", "| Số ngày xảy ra phân biệt (sqldate) |"),
    ("`event_time` = GDELT 2.0 `dateadded` (UTC 15-minute publication slot); `occurred_date` = `sqldate` (day the event happened, often earlier when old events are re-reported). `fractiondate` is GDELT's decimal-year approximation `year + ((month-1)*30 + day)/365` of `sqldate`, cross-checked row by row. The Silver table stores UTC timestamps.",
     "`event_time` = `dateadded` của GDELT 2.0 (slot đăng bài 15 phút, UTC); `occurred_date` = `sqldate` (ngày sự kiện xảy ra, thường sớm hơn khi sự kiện cũ được nhắc lại). `fractiondate` là xấp xỉ năm thập phân `year + ((month-1)*30 + day)/365` của `sqldate`, được đối chiếu từng dòng. Bảng Silver lưu mốc thời gian UTC."),
    ("Reporting lag (publication date − occurred date):", "Độ trễ đưa tin (ngày đăng − ngày xảy ra):"),
    ("| Lag | Rows |", "| Độ trễ | Số dòng |"),
    ("| 0 (same day) |", "| 0 (cùng ngày) |"),
    ("| 1 day |", "| 1 ngày |"),
    (" days |", " ngày |"),
    ("| > 1 year |", "| > 1 năm |"),
    ("#### Country-code checks", "#### Kiểm tra mã quốc gia"),
    ("| actor1countrycode not ISO alpha-3 (invalid) |", "| actor1countrycode không phải ISO alpha-3 (sai định dạng) |"),
    ("| actor1countrycode not in allow-list (unknown) |", "| actor1countrycode không có trong allow-list (unknown) |"),
    ("| actiongeo_countrycode invalid format |", "| actiongeo_countrycode sai định dạng |"),
    ("| out-of-range coordinates |", "| tọa độ ngoài phạm vi |"),
    ("Top unknown actor country codes (candidates for the ISO alpha-3 allow-list):",
     "Các mã quốc gia actor chưa biết nhiều nhất (ứng viên cho allow-list ISO alpha-3):"),
    ("Top unknown geo country codes (candidates for the FIPS alpha-2 allow-list):",
     "Các mã quốc gia địa lý chưa biết nhiều nhất (ứng viên cho allow-list FIPS alpha-2):"),
    ("### Content sanity", "### Kiểm tra hợp lý về nội dung"),
    ("Event-category distribution (CAMEO root codes):", "Phân bố loại sự kiện (mã gốc CAMEO):"),
    ("| Root | CAMEO category | Rows | % | Avg tone |", "| Gốc | Loại CAMEO | Số dòng | % | Tone TB |"),
    ("Top 10 action-geography countries:", "Top 10 quốc gia nơi diễn ra sự kiện (action geo):"),
    ("### Null rates — key columns", "### Tỷ lệ null — các cột chính"),
    ("| Column | Null % |", "| Cột | % null |"),
    ("### Daily volume by publication date (`event_date` = date of `dateadded`)",
     "### Khối lượng theo ngày đăng (`event_date` = ngày của `dateadded`)"),
    ("| Publication date | Rows | Flagged |", "| Ngày đăng | Số dòng | Bị gắn cờ |"),
    ("### Silver build runs (lake.silver.gdelt_job_runs)", "### Các lần build Silver (lake.silver.gdelt_job_runs)"),
    ("| Run ts (UTC) | Batch | Received | Unparsed | Deduped | New | Already present | s |",
     "| Thời điểm chạy (UTC) | Batch | Nhận | Không parse được | Sau khử trùng | Mới | Đã có | giây |"),
    ("### Schema", "### Lược đồ"),
    ("— types as registered in the Iceberg catalog (`event_date` is derived from `event_time`; the `dq_flags`/`is_valid` pair carries row-level validation; the last block is lineage):",
     "— kiểu dữ liệu như đăng ký trong Iceberg catalog (`event_date` suy ra từ `event_time`; cặp `dq_flags`/`is_valid` mang kết quả kiểm định từng dòng; khối cuối là truy vết nguồn gốc):"),
    ("| Column | Type |", "| Cột | Kiểu |"),
    ("| Articles |", "| Số bài |"),
    ("| Distinct gkgrecordid |", "| Số gkgrecordid phân biệt |"),
    ("| Duplicate rows |", "| Dòng trùng |"),
    ("| Valid (no hard flag) |", "| Hợp lệ (không có cờ nghiêm trọng) |"),
    ("| pub_time range (UTC) |", "| Khoảng pub_time (UTC) |"),
    ("| Distinct 15-min source files |", "| Số file nguồn 15 phút phân biệt |"),
    ("| Distinct news sources |", "| Số nguồn tin phân biệt |"),
    ("| Avg themes / persons / orgs / locations per article |", "| TB theme / người / tổ chức / địa điểm mỗi bài |"),
    ("| Avg tone |", "| Tone TB |"),
    ("### GKG validation flags", "### Cờ kiểm định GKG"),
    ("Hard flags make `is_valid=false`: `missing_pub_time`, `pub_time_not_slot`, `out_of_range_tone`, `missing_document_url`. `no_themes` is informational.",
     "Cờ nghiêm trọng làm `is_valid=false`: `missing_pub_time`, `pub_time_not_slot`, `out_of_range_tone`, `missing_document_url`. `no_themes` chỉ mang tính thông tin."),
    ("### Top themes (articles)", "### Chủ đề (theme) nhiều nhất (số bài)"),
    ("### Top persons (articles)", "### Nhân vật nhiều nhất (số bài)"),
    ("### Top organizations (articles)", "### Tổ chức nhiều nhất (số bài)"),
    ("| Theme | Articles |", "| Chủ đề | Số bài |"),
    ("| Person | Articles |", "| Nhân vật | Số bài |"),
    ("| Organization | Articles |", "| Tổ chức | Số bài |"),
    ("### Daily article volume", "### Số bài theo ngày"),
    ("| pub_date | Articles |", "| pub_date | Số bài |"),
]

ANALYTICS = [
    ("# Analytics, Serving & Dashboard Report — Weeks 6–7",
     "# Báo cáo phân tích, phục vụ truy vấn và dashboard — Tuần 6–7"),
    ("## Design", "## Thiết kế"),
    ("""**New Gold aggregates** (`src/streaming/window_aggregations.py`, same
15m/1h/24h tumbling event-time windows, same idempotent MERGE + keyed
changelog contract as W5):""",
     """**Các tổng hợp Gold mới** (`src/streaming/window_aggregations.py`, cùng các
cửa sổ tumbling theo event time 15m/1h/24h, cùng cơ chế MERGE idempotent + changelog
có khóa như tuần 5):"""),
    ("| Aggregate | Source | Key | Serving table |", "| Tổng hợp | Nguồn | Khóa | Bảng phục vụ |"),
    ("| 1°×1° action-location cell |", "| ô lưới 1°×1° theo nơi diễn ra |"),
    ("| GKG articles | theme / person / organization (+ `total`) |",
     "| Bài báo GKG | theme / person / organization (+ `total`) |"),
    ("""GKG articles are de-duplicated on `gkgrecordid` before the explode
(`dropDuplicatesWithinWatermark`), so a replayed slot cannot inflate topic
counts — inflated counts would fabricate bursts. The topic query keeps ~10⁶
open (window, topic) groups under the 48 h watermark, so streaming state moved
to **RocksDB** (changelog checkpointing).""",
     """Bài GKG được khử trùng lặp theo `gkgrecordid` trước khi explode
(`dropDuplicatesWithinWatermark`), nên replay lại một slot không thể thổi phồng
số đếm topic — số đếm bị thổi phồng sẽ tạo ra bùng nổ giả. Query topic giữ ~10⁶
nhóm (cửa sổ, topic) đang mở dưới watermark 48 giờ, nên state streaming được
chuyển sang **RocksDB** (checkpoint dạng changelog)."""),
    ("""**Burst score** (`src/analytics/burst_detection.py`) for subject *s* in window
*w* of granularity *g*:""",
     """**Điểm bùng nổ** (`src/analytics/burst_detection.py`) của đối tượng *s* trong
cửa sổ *w* ở độ chi tiết *g*:"""),
    ("""* share `p = observed / window_total` — volume-normalized, so the daily news
  cycle and feed growth do not read as bursts;""",
     """* tỷ trọng `p = observed / window_total` — chuẩn hóa theo khối lượng, để chu
  kỳ tin tức trong ngày và sự tăng trưởng của nguồn không bị coi là bùng nổ;"""),
    ("""* baseline `μ, σ` = mean/std of `p` over the previous *B* windows (24 h of 15-min,
  7 d of hourly, 28 d of daily windows), missing windows = 0, but only windows
  where the source had data count (`base_windows`);""",
     """* baseline `μ, σ` = trung bình/độ lệch chuẩn của `p` trên *B* cửa sổ trước đó
  (24 giờ cửa sổ 15 phút, 7 ngày cửa sổ 1 giờ, 28 ngày cửa sổ 1 ngày), cửa sổ
  thiếu = 0, nhưng chỉ tính các cửa sổ mà nguồn có dữ liệu (`base_windows`);"""),
    ("""* noise floor `sqrt(max(μ, 1/N)(1−μ)/N)` (binomial error of a share at volume N);""",
     """* sàn nhiễu `sqrt(max(μ, 1/N)(1−μ)/N)` (sai số nhị thức của tỷ trọng ở khối lượng N);"""),
    ("""* **burst** ⇔ observed ≥ 5/10/30 (15m/1h/24h) ∧ base_windows ≥ 16/12/3 ∧ z ≥ 3 ∧ lift ≥ 3.""",
     """* **bùng nổ** ⇔ observed ≥ 5/10/30 (15m/1h/24h) ∧ base_windows ≥ 16/12/3 ∧ z ≥ 3 ∧ lift ≥ 3."""),
    ("""Implemented with RANGE window frames over the window index (no zero-filling
join). `--follow` consumes the Gold changelog and re-scores exactly the windows
each micro-batch touched, so a burst is visible one trigger after its aggregate
lands.""",
     """Cài đặt bằng RANGE window frame trên chỉ số cửa sổ (không cần join để điền 0).
`--follow` đọc changelog Gold và tính lại điểm đúng những cửa sổ mà mỗi
micro-batch chạm tới, nên một bùng nổ hiển thị ngay sau một trigger kể từ khi
tổng hợp của nó được ghi."""),
    ("""**Required function** — *which topics increased most strongly in the latest
window relative to historical behavior?*""",
     """**Chức năng bắt buộc** — *chủ đề nào tăng mạnh nhất trong cửa sổ gần nhất so
với hành vi lịch sử?*"""),
    ("""**Geographical concentration**: `gdelt.geo_concentration` — Herfindahl index
over countries' share of located events per window, its inverse (effective
number of countries) and the top country's share; the map panel reads
`gold_geo_agg`.""",
     """**Mức độ tập trung địa lý**: `gdelt.geo_concentration` — chỉ số Herfindahl
trên tỷ trọng sự kiện có vị trí của từng quốc gia mỗi cửa sổ, nghịch đảo của nó
(số quốc gia hiệu dụng) và tỷ trọng của quốc gia đứng đầu; panel bản đồ đọc
`gold_geo_agg`."""),
    ("""**Latency instrumentation**: every Gold/burst row carries `max_ingest_ts`
(newest Kafka CreateTime among its inputs) and `updated_at` (Spark batch
commit); ClickHouse logs each revision's arrival (`gold_latency_log`), so
`gdelt.pipeline_latency` splits end-to-end latency into ingest→Spark and
Spark→serving without extra probes. Spark progress events (rows/s, Kafka lag,
state size) land in `gdelt.stream_progress`; producer/ClickHouse-consumer
offsets in `gdelt.kafka_offsets` (`src/monitoring/kafka_lag.py`).""",
     """**Đo độ trễ**: mỗi dòng Gold/burst mang `max_ingest_ts` (Kafka CreateTime
mới nhất trong các đầu vào) và `updated_at` (thời điểm commit batch Spark);
ClickHouse ghi lại thời điểm mỗi phiên bản đến (`gold_latency_log`), nên
`gdelt.pipeline_latency` tách độ trễ đầu-cuối thành ingest→Spark và
Spark→serving mà không cần probe riêng. Sự kiện tiến độ Spark (dòng/giây, Kafka
lag, kích thước state) ghi vào `gdelt.stream_progress`; offset của producer và
consumer ClickHouse ghi vào `gdelt.kafka_offsets` (`src/monitoring/kafka_lag.py`)."""),
    ("""**Dashboard**: Grafana at http://localhost:3000 (provisioned from
`docker/grafana/`, generator `build_dashboard.py`): headline stats, country
time series, CAMEO mix, rising-topics table, event map, theme attention, bursts
per window, concentration, and wall-clock pipeline panels (latency, processing
rate, ingest rate, lag).""",
     """**Dashboard**: Grafana tại http://localhost:3000 (provision từ
`docker/grafana/`, sinh bởi `build_dashboard.py`): số liệu tổng quan, chuỗi thời
gian theo quốc gia, cơ cấu CAMEO, bảng chủ đề đang lên, bản đồ sự kiện, mức độ
chú ý theo theme, số bùng nổ mỗi cửa sổ, độ tập trung, và các panel vận hành
pipeline theo giờ thực (độ trễ, tốc độ xử lý, tốc độ nạp, lag)."""),
    ("## Validation (Spark over Iceberg)", "## Kiểm định (Spark trên Iceberg)"),
    ("### Topic Gold ↔ GKG Silver reconciliation", "### Đối soát topic Gold ↔ GKG Silver"),
    ("Silver truth: ", "Chuẩn đối chiếu Silver: "),
    (" articles; ", " bài; "),
    (" theme, ", " lượt gán theme, "),
    (" person, ", " lượt gán person, "),
    (" organization assignments.", " lượt gán organization."),
    ("| Gold top themes (24h summed) | Silver top themes |", "| Theme top Gold (cộng 24h) | Theme top Silver |"),
    ("### Geo cells ↔ Events Silver", "### Ô địa lý ↔ Events Silver"),
    (" Silver events (", " sự kiện Silver ("),
    (") carry usable action coordinates.", ") có tọa độ nơi diễn ra dùng được."),
    ("| Cell-windows |", "| Ô × cửa sổ |"),
    ("### Burst scores", "### Điểm bùng nổ"),
    ("| Subject type | Windows | Scored rows | Bursts |", "| Loại đối tượng | Số cửa sổ | Dòng được chấm | Số bùng nổ |"),
    ("Independent recomputation of the top-z row per granularity (base windows / baseline mean share / z):",
     "Tính lại độc lập dòng có z cao nhất ở mỗi độ chi tiết (base windows / tỷ trọng TB baseline / z):"),
    ("| Row | Spark (RANGE frames) | Python recompute |", "| Dòng | Spark (RANGE frame) | Tính lại bằng Python |"),
    ("### Required function — which topics increased most strongly?",
     "### Chức năng bắt buộc — chủ đề nào tăng mạnh nhất?"),
    (" on ClickHouse, or ", " trên ClickHouse, hoặc "),
    (" on the lake. Latest window of each granularity in the dataset:",
     " trên lake. Cửa sổ gần nhất của mỗi độ chi tiết trong dữ liệu:"),
    (" window starting ", " — cửa sổ bắt đầu "),
    ("| # | Type | Subject | Observed | Expected | Lift | z | Burst |",
     "| # | Loại | Đối tượng | Quan sát | Kỳ vọng | Lift | z | Bùng nổ |"),
    ("| yes |", "| có |"),
    ("## Serving layer (ClickHouse)", "## Tầng phục vụ truy vấn (ClickHouse)"),
    ("| Table | Granularity | Windows | Rows (FINAL) |", "| Bảng | Độ chi tiết | Số cửa sổ | Số dòng (FINAL) |"),
    ("(serving-side answer)", "(trả lời phía phục vụ)"),
    ("| Window | Type | Subject | Observed | Expected | Lift | z | Burst |",
     "| Cửa sổ | Loại | Đối tượng | Quan sát | Kỳ vọng | Lift | z | Bùng nổ |"),
    ("### Geographical concentration (24h windows)", "### Mức độ tập trung địa lý (cửa sổ 24h)"),
    ("| Day | Events | Countries | HHI | Effective countries | Top | Top share |",
     "| Ngày | Sự kiện | Số quốc gia | HHI | Số quốc gia hiệu dụng | Đứng đầu | Tỷ trọng đứng đầu |"),
    ("## End-to-end latency and throughput (live runs)", "## Độ trễ đầu-cuối và thông lượng (chạy live)"),
    ("Latest live run (started ", "Lần chạy live gần nhất (bắt đầu "),
    ("on Compose, ", "trên Compose, "),
    (" on Kubernetes): data not yet in the pipeline ingested at a fixed pace (or live from GDELT) while the Gold job (`--stream`, 10 s trigger) and burst detection (`--follow`, 20 s trigger) ran continuously. **One sample per micro-batch and aggregate type**: newest Kafka publish time among the batch's inputs → its arrival in ClickHouse (`gdelt.pipeline_latency_batches`).",
     " trên Kubernetes): dữ liệu chưa có trong pipeline được nạp với nhịp cố định (hoặc live từ GDELT) trong khi job Gold (`--stream`, trigger 10 s) và phát hiện bùng nổ (`--follow`, trigger 20 s) chạy liên tục. **Một mẫu cho mỗi micro-batch và loại tổng hợp**: thời điểm publish Kafka mới nhất trong đầu vào của batch → thời điểm nó đến ClickHouse (`gdelt.pipeline_latency_batches`)."),
    ("| Record type | Batches | Revisions | E2E p50 (s) | E2E p95 (s) | E2E max (s) | Publish→Spark commit p50 (s) | Commit→ClickHouse p50 (s) |",
     "| Loại bản ghi | Số batch | Số phiên bản | E2E p50 (s) | E2E p95 (s) | E2E max (s) | Publish→commit Spark p50 (s) | Commit→ClickHouse p50 (s) |"),
    ("Reading the split: *publish→commit* = waiting for the next trigger + aggregation (`updated_at` is taken at batch start); *commit→ClickHouse* = Iceberg MERGE (runs before the changelog is emitted) + Kafka + the 1 s Kafka-engine flush — the MERGE dominates, largest for the topic query. Per-revision quantiles (`gdelt.pipeline_latency`) are NOT a latency measure for bursts: a re-score rewrites every subject of a touched window, most with no new input and an old `max_ingest_ts`:",
     "Cách đọc: *publish→commit* = chờ trigger kế tiếp + tổng hợp (`updated_at` lấy ở đầu batch); *commit→ClickHouse* = Iceberg MERGE (chạy trước khi phát changelog) + Kafka + flush 1 s của Kafka engine — MERGE chiếm phần lớn, lớn nhất ở query topic. Phân vị theo từng phiên bản (`gdelt.pipeline_latency`) KHÔNG phải thước đo độ trễ cho burst: mỗi lần chấm lại ghi đè mọi đối tượng của cửa sổ bị chạm, phần lớn không có đầu vào mới và mang `max_ingest_ts` cũ:"),
    ("| Record type | Per-revision p50 (s) | Per-revision p95 (s) |",
     "| Loại bản ghi | p50 theo phiên bản (s) | p95 theo phiên bản (s) |"),
    ("### Streaming progress during the live run", "### Tiến độ streaming trong lần chạy live"),
    ("`num_input_rows` counts rows after the 3-granularity expansion for Gold queries. The burst job's trigger duration (~20 s) is at its 20 s interval: re-scoring the touched 24 h windows (~19k subjects each) dominates — the window-size/latency trade-off W10 will quantify.",
     "`num_input_rows` đếm số dòng sau khi nhân 3 độ chi tiết ở các query Gold. Thời gian trigger của job burst (~20 s) chạm khoảng 20 s: phần lớn là chấm lại các cửa sổ 24h bị chạm (~19k đối tượng mỗi cửa sổ) — đánh đổi kích thước cửa sổ/độ trễ mà tuần 10 sẽ định lượng."),
    ("| Query | Batches | Input rows | Avg rows/s | Trigger p50 (s) | Trigger p95 (s) | Max Kafka lag | Max state rows |",
     "| Query | Số batch | Dòng đầu vào | Dòng/s TB | Trigger p50 (s) | Trigger p95 (s) | Kafka lag tối đa | Số dòng state tối đa |"),
    ("## Reproduce", "## Tái lập"),
    ("# … per day, or the producer with --end-date", "# … từng ngày, hoặc producer với --end-date"),
    ("# Gold incl. geo + topic", "# Gold gồm geo + topic"),
    ("# burst scores + answer", "# điểm bùng nổ + câu trả lời"),
    ("# live latency run", "# đo độ trễ live"),
    ("# this report", "# báo cáo này"),
]

SCALEOUT = [
    ("# Scale-out experiment — ", "# Thí nghiệm scale-out — "),
    ("over the same Kafka backlog, ", "trên cùng một backlog Kafka, "),
    ("Gold job (", "Job Gold ("),
    ("""fresh checkpoints per run, target """, """checkpoint mới cho mỗi lần chạy, môi trường """),
    (". *Processing* = longest per-query sum of\nmicro-batch durations (excludes pod scheduling / JVM start, included in *wall*).",
     ". *Xử lý* = tổng thời gian các micro-batch của query lâu nhất\n(không gồm thời gian xếp lịch pod / khởi động JVM, phần này có trong *wall*)."),
    ("| Executors | Wall (s) | Processing (s) | Speedup vs first | Source events | Events/s |",
     "| Số executor | Wall (s) | Xử lý (s) | Tăng tốc so với lần đầu | Số sự kiện nguồn | Sự kiện/s |"),
    ("Logs: ", "Log: "),
    (". Per-batch metrics: ", ". Số liệu từng batch: "),
]

FAULT = GOLD + [
    ("# Fault-injection experiment — ", "# Thí nghiệm tiêm lỗi — "),
    ("Target `", "Môi trường `"),
    ("`, Gold job `", "`, job Gold `"),
    (" executors,\n", " executor,\n"),
    (", Job backoffLimit 3, checkpoints ", ", Job backoffLimit 3, checkpoint "),
    ("## Timeline", "## Diễn biến"),
    ("| UTC | Event |", "| UTC | Sự kiện |"),
    (" started (", " bắt đầu ("),
    (" executors, maxOffsetsPerTrigger=", " executor, maxOffsetsPerTrigger="),
    ("First micro-batch committed (driver ", "Micro-batch đầu tiên đã commit (driver "),
    ("KILLED executor ", "ĐÃ GIẾT executor "),
    ("KILLED driver ", "ĐÃ GIẾT driver "),
    ("(Job will start a new driver)", "(Job sẽ tạo driver mới)"),
    ("KILLED Kafka broker kafka-1 (StatefulSet recreates it)",
     "ĐÃ GIẾT broker Kafka kafka-1 (StatefulSet tạo lại)"),
    ("| Job completed |", "| Job hoàn thành |"),
    ("| Job FAILED |", "| Job THẤT BẠI |"),
    ("## Driver recovery", "## Khôi phục driver"),
    ("First micro-batch committed after the driver kill: ", "Micro-batch đầu tiên commit sau khi giết driver: "),
    (" s** later\n(new pod scheduling + JVM start + checkpoint restore + the re-processed batch).",
     " s** sau đó\n(xếp lịch pod mới + khởi động JVM + khôi phục checkpoint + chạy lại batch dở dang)."),
    ("### Replay of the interrupted micro-batch (country query)",
     "### Chạy lại micro-batch bị gián đoạn (query country)"),
    ("| Evidence | Value |", "| Bằng chứng | Giá trị |"),
    ("| Last batch whose sink output driver 1 logged |", "| Batch cuối mà driver 1 đã ghi log sink |"),
    ("| Checkpoint state seen by driver 2 at start |", "| Trạng thái checkpoint driver 2 thấy khi khởi động |"),
    ("| First batch driver 2 ran |", "| Batch đầu tiên driver 2 chạy |"),
    ("""Spark writes `offsets/N` before running batch N and `commits/N` after its sink
finished. `replay=N` means batch N was planned but not committed when the driver
died, so the new driver re-ran it with the same Kafka offsets (**at-least-once**).
If driver 1 had already logged batch N, its sink wrote that batch twice — the
reconciliation below shows whether that produced duplicates.""",
     """Spark ghi `offsets/N` trước khi chạy batch N và `commits/N` sau khi sink xong.
`replay=N` nghĩa là batch N đã được lập kế hoạch nhưng chưa commit khi driver
chết, nên driver mới chạy lại nó với cùng offset Kafka (**at-least-once**).
Nếu driver 1 đã ghi log batch N, sink đã ghi batch đó hai lần — phần đối soát
bên dưới cho thấy việc đó có tạo ra bản trùng hay không."""),
    ("Micro-batches around the kill (`gdelt.stream_progress`, query gdelt-gold-country_fault;\nan interrupted batch emits no progress event, the re-run emits one):",
     "Các micro-batch quanh thời điểm giết (`gdelt.stream_progress`, query gdelt-gold-country_fault;\nbatch bị gián đoạn không phát sự kiện tiến độ, lần chạy lại thì có):"),
    ("## Correctness after the faults", "## Tính đúng đắn sau sự cố"),
    ("""If every row below says OK / EXACT / MATCHES, no event was lost and the
re-processed batches produced no duplicate counts (idempotent MERGE sinks).""",
     """Nếu mọi dòng bên dưới là OK / EXACT / MATCHES thì không sự kiện nào bị mất và
các batch chạy lại không tạo số đếm trùng (sink MERGE idempotent)."""),
]

TABLES = {
    "gold_validation.md": GOLD,
    "data_quality_report.md": DQ,
    "analytics_report.md": ANALYTICS,
    "results.md": SCALEOUT,        # experiments/scaleout-*/
    "report.md": FAULT,            # experiments/fault-*/
}


# phrases that only appear in some runs (no "not found" warning)
OPTIONAL = {"KILLED executor ", "KILLED Kafka broker kafka-1 (StatefulSet recreates it)",
            "| Job completed |", "| Job FAILED |"}


def translate(text, pairs):
    missing = []
    for en, vi in sorted(pairs + COMMON, key=lambda p: -len(p[0])):
        if en in text:
            text = text.replace(en, vi)
        elif (en, vi) not in COMMON and en not in OPTIONAL:
            missing.append(en)
    text = re.sub(r"(\d) of (\d)", r"\1 trên \2", text)   # "6,943,942 of 7,140,847"
    return text, missing


def main(paths):
    for p in map(Path, paths):
        if p.name.endswith(".vi.md") or p.name not in TABLES:
            continue
        text, missing = translate(p.read_text(encoding="utf-8"), TABLES[p.name])
        note = ("<!-- Bản tiếng Việt sinh tự động từ {} bởi src/common/report_vi.py; "
                "số liệu và bảng giữ nguyên như bản gốc. -->\n").format(p.name)
        out = p.with_name(p.stem + ".vi.md")
        out.write_text(note + text, encoding="utf-8")
        print("[vi] wrote {}".format(out))
        # OK/MISMATCH wordings exclude each other, so one of the pair is always absent.
        for en in (m for m in missing if "MISMATCH" not in m and "NOT MATCH" not in m):
            print("[vi] {}: phrase not found: {}".format(p.name, re.sub(r"\s+", " ", en)[:80]),
                  file=sys.stderr)


if __name__ == "__main__":
    main(sys.argv[1:])
