# BIG DATA STORAGE AND PROCESSING — Capstone Project Topics 2026

> **Project 2: Global News Event Stream Analytics with GDELT**
>
> **Team size:** 3 students
> **Duration:** 12 weeks
> **Primary focus:** Distributed storage, processing, scalability and fault tolerance

---

## Common Requirements for All Projects

Each project must result in a working distributed Big Data system, not merely a notebook, a set of scripts, or a dashboard. The expected end-to-end flow is:

**Data Sources → Ingestion → Distributed/Object Storage → Data Lake/Table Layer → Distributed Processing → Query/Serving → Dashboard**

- Deployment must use **Kubernetes or a cloud environment**. A single-machine Docker Compose deployment alone does not satisfy the project requirement.
- The system must include reproducible ingestion, distributed storage and/or processing, meaningful analytical workloads, a dashboard, quantitative scalability tests, and at least one fault-injection/recovery experiment.
- A target processed dataset size of approximately **20–100 GB** is recommended. A smaller dataset is acceptable only when record count, velocity, joins, or computational complexity still creates a meaningful distributed-processing problem.
- **Machine learning is optional.** ML/AI may be used as a stretch component, but it must not replace the storage, processing, and systems-engineering objectives of the course.
- Students must justify major architectural decisions rather than simply assembling technologies. Equivalent technologies may replace the reference stack when technically justified.

## Common Deliverables

(Listed under Project 1 in the PDF; Project 2 says "common project deliverables plus …".)

Git repository; deployment configuration; architecture diagram; dataset/data-quality report; reproducible setup guide; working end-to-end demo; dashboard; experiment logs/results; final technical report; 15–20 minute presentation.

## Common 12-Week Milestones

| Week   | Expected milestone                                                    |
|--------|-----------------------------------------------------------------------|
| W1     | Topic confirmation, business/research question, dataset exploration   |
| W2     | Architecture design, data model, capacity estimate, experiment plan |
| W3–4   | Distributed environment, ingestion pipeline, raw storage            |
| W5     | Data cleaning, schema design, curated storage                         |
| W6–7   | Distributed batch/stream processing                                   |
| W8     | Analytical queries and serving layer                                  |
| W9     | Dashboard and end-to-end integration                                  |
| W10    | Scalability experiments                                               |
| W11    | Fault-tolerance and performance experiments                           |
| W12    | Final analysis, report, reproducible demo, presentation               |

---

# PROJECT 2: Global News Event Stream Analytics with GDELT

**Focus:** streaming, window processing, latency and processing semantics
**Recommended level:** Advanced

## Project Background

Global news is a high-velocity, heterogeneous stream in which events, organizations, locations and themes change continuously. GDELT provides event, mention and knowledge-graph data in frequent updates, making it well suited for studying stream ingestion, time windows, incremental computation and near-real-time serving.

## Business Question

How can a distributed streaming platform identify emerging events and significant changes in global news attention with low processing latency and correct recovery behavior?

## Dataset

Use **GDELT 2.0 Events** and optionally **Mentions** and/or the **Global Knowledge Graph**. Use a historical period large enough for batch baselines and ingest or replay new updates as a stream.

- **Official source:** [GDELT Data Portal](https://www.gdeltproject.org/data.html)

## Minimum Requirements

1. Automated retrieval of GDELT files and ingestion into Kafka or an equivalent message system.
2. Immutable raw storage plus normalized Silver/curated data and aggregate Gold tables.
3. Streaming processing with Spark Structured Streaming, Flink or equivalent using multiple time windows.
4. Historical analytical storage and near-real-time query/serving layer.
5. Live or replayed dashboard, end-to-end latency measurement, and failure/recovery testing.

## Reference Architecture

```
GDELT → Downloader → Kafka → Flink/Spark Streaming → Iceberg → Druid/ClickHouse → Dashboard
```

## Mandatory Analytics

- Event counts by country/time and event-category distribution.
- Top emerging themes/entities and media-attention trends.
- Geographical concentration and 15-minute, 1-hour and 24-hour rolling views.
- Burst detection relative to a historical baseline.
- A required function answering: **which topics increased most strongly in the latest window relative to historical behavior?**

## System Experiments

- **Throughput:** increase replay/input rate and measure records/s, processing rate, Kafka lag and resource use.
- **Window size:** compare short, medium and long windows and quantify the latency/resource trade-off.
- **Scale-out:** run the same stream workload with different worker counts.
- **Failure:** terminate a stream worker or consumer; investigate lost/duplicate records, checkpoint restoration, offsets and recovery time. Explicitly discuss the observed processing semantics.

## Baseline

```
GDELT → Kafka → Spark Structured Streaming/Flink → Iceberg → ClickHouse/Druid → Grafana/Superset
```

with historical data and simulated live updates.

## Stretch Goals

- Compare Spark Structured Streaming and Flink.
- Investigate exactly-once vs at-least-once behavior.
- Event time vs processing time.
- Watermarks and late data.
- Automated topic-burst alerts.

## Deliverables

Common project deliverables plus:
- Streaming throughput/latency report
- Checkpoint/recovery evidence
- A demo in which an emerging event becomes visible on the dashboard during replay

## Evaluation Criteria

| Criterion                              | Weight |
|----------------------------------------|--------|
| Architecture and streaming design      | 15%    |
| Ingestion pipeline                     | 15%    |
| Storage and data model                 | 10%    |
| Streaming processing correctness       | 20%    |
| Analytics                              | 10%    |
| Throughput and scalability experiments | 15%    |
| Fault tolerance and recovery analysis  | 10%    |
| Dashboard, report and presentation     | 5%     |

---

*Extracted from: BDSP_6_Project_Topics_2026.pdf — Big Data Storage and Processing, Capstone Project Topics 2026.*
