# Run Guides / Hướng dẫn chạy

Step-by-step guides for running the GDELT pipeline yourself — on the laptop,
on a local Kubernetes rehearsal, and on a rented Google Kubernetes Engine
cluster — and for reading the data, dashboards and reports it produces.

Hướng dẫn từng bước để tự chạy pipeline GDELT — trên laptop, trên Kubernetes
chạy thử ở máy, và trên cluster GKE thuê của Google Cloud — cùng cách đọc dữ
liệu, dashboard và báo cáo.

| # | English | Tiếng Việt | What it covers / Nội dung |
|---|---|---|---|
| 1 | [Local (Docker Compose)](en/01-local.md) | [Chạy local (Docker Compose)](vi/01-local.md) | Laptop, no cost — development and small demos / Laptop, miễn phí — phát triển và demo nhỏ |
| 2 | [Kubernetes rehearsal (k3d)](en/02-k3d.md) | [Chạy thử Kubernetes (k3d)](vi/02-k3d.md) | Same manifests as the cloud, on the laptop / Cùng manifest với cloud, chạy trên laptop |
| 3 | [Google Cloud (GKE)](en/03-gke.md) | [Google Cloud (GKE)](vi/03-gke.md) | Renting, setup, deploy, 5–6 day run plan, experiments, teardown / Thuê, setup, deploy, lịch chạy 5–6 ngày, thí nghiệm, dọn dẹp |
| 4 | [Reading data & reports](en/04-results.md) | [Đọc dữ liệu & báo cáo](vi/04-results.md) | Grafana, ClickHouse, Iceberg, reports, experiment results / Grafana, ClickHouse, Iceberg, báo cáo, kết quả thí nghiệm |

Recommended order / Thứ tự nên đọc: **1 → 2 → 3 → 4**. Do guide 2 completely
before renting anything: every problem found on k3d is free to fix. /
Làm xong hướng dẫn 2 trước khi thuê: lỗi nào phát hiện trên k3d thì sửa miễn phí.

Architecture and design decisions: [`docs/architecture.md`](../architecture.md).
