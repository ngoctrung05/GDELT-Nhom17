<!-- Bản tiếng Việt sinh tự động từ results.md bởi src/common/report_vi.py; số liệu và bảng giữ nguyên như bản gốc. -->
# Thí nghiệm scale-out — 2026-12-09 19:02 UTC

Job Gold (`country,category`) trên cùng một backlog Kafka, `maxOffsetsPerTrigger=100000`,
checkpoint mới cho mỗi lần chạy, môi trường gke. *Xử lý* = tổng thời gian các micro-batch của query lâu nhất
(không gồm thời gian xếp lịch pod / khởi động JVM, phần này có trong *wall*).

| Số executor | Wall (s) | Xử lý (s) | Tăng tốc so với lần đầu | Số sự kiện nguồn | Sự kiện/s |
|---|---|---|---|---|---|
| 2 | 2726 | 2691.6 | 1.0 | 7140847 | 2653 |

Log: `scaleout-20261210-0115/*.log`. Số liệu từng batch: `gdelt.stream_progress` (ClickHouse).
