<!-- Bản tiếng Việt sinh tự động từ results.md bởi src/common/report_vi.py; số liệu và bảng giữ nguyên như bản gốc. -->
# Thí nghiệm scale-out — 2026-12-09 11:08 UTC

Job Gold (`country,category,geo`) trên cùng một backlog Kafka, `maxOffsetsPerTrigger=500000`,
checkpoint mới cho mỗi lần chạy, môi trường gke. *Xử lý* = tổng thời gian các micro-batch của query lâu nhất
(không gồm thời gian xếp lịch pod / khởi động JVM, phần này có trong *wall*).

| Số executor | Wall (s) | Xử lý (s) | Tăng tốc so với lần đầu | Số sự kiện nguồn | Sự kiện/s |
|---|---|---|---|---|---|
| 1 | 4135 | 4097.7 | 1.0 | 7140847 | 1742 |
| 2 | 2313 | 2270.3 | 1.8 | 7140847 | 3145 |
| 4 | 1663 | 1600.8 | 2.56 | 7140847 | 4460 |

Log: `scaleout-20261209-1551/*.log`. Số liệu từng batch: `gdelt.stream_progress` (ClickHouse).
