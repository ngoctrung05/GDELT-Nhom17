# Scale-out experiment — 2026-12-09 11:08 UTC

Gold job (`country,category,geo`) over the same Kafka backlog, `maxOffsetsPerTrigger=500000`,
fresh checkpoints per run, target gke. *Processing* = longest per-query sum of
micro-batch durations (excludes pod scheduling / JVM start, included in *wall*).

| Executors | Wall (s) | Processing (s) | Speedup vs first | Source events | Events/s |
|---|---|---|---|---|---|
| 1 | 4135 | 4097.7 | 1.0 | 7140847 | 1742 |
| 2 | 2313 | 2270.3 | 1.8 | 7140847 | 3145 |
| 4 | 1663 | 1600.8 | 2.56 | 7140847 | 4460 |

Logs: `scaleout-20261209-1551/*.log`. Per-batch metrics: `gdelt.stream_progress` (ClickHouse).
