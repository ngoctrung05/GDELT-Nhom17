<!-- Bản tiếng Việt sinh tự động từ results.md bởi src/common/report_vi.py; số liệu và bảng giữ nguyên như bản gốc. -->
# Thí nghiệm scale-out — 2026-12-09 20:07 UTC

Job Gold (`country,category`) trên cùng một backlog Kafka, `maxOffsetsPerTrigger=2000000`,
checkpoint mới cho mỗi lần chạy, môi trường gke. *Xử lý* = tổng thời gian các micro-batch của query lâu nhất
(không gồm thời gian xếp lịch pod / khởi động JVM, phần này có trong *wall*).

| Số executor | Wall (s) | Xử lý (s) | Tăng tốc so với lần đầu | Số sự kiện nguồn | Sự kiện/s |
|---|---|---|---|---|---|
| 2 | 1955 | 1918.7 | 1.0 | 7140847 | 3721 |

Log: `scaleout-20261210-0233/*.log`. Số liệu từng batch: `gdelt.stream_progress` (ClickHouse).
