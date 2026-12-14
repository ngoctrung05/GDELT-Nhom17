# Scale-out experiment — 2026-12-09 19:02 UTC

Gold job (`country,category`) over the same Kafka backlog, `maxOffsetsPerTrigger=100000`,
fresh checkpoints per run, target gke. *Processing* = longest per-query sum of
micro-batch durations (excludes pod scheduling / JVM start, included in *wall*).

| Executors | Wall (s) | Processing (s) | Speedup vs first | Source events | Events/s |
|---|---|---|---|---|---|
| 2 | 2726 | 2691.6 | 1.0 | 7140847 | 2653 |

Logs: `scaleout-20261210-0115/*.log`. Per-batch metrics: `gdelt.stream_progress` (ClickHouse).
