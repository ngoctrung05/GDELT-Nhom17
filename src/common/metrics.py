"""Pipeline metrics -> ClickHouse (gdelt.stream_progress / gdelt.kafka_offsets).

Pure-stdlib HTTP inserts (urllib), so the same helper runs inside the Spark
driver (listener) and in host-side monitors without extra dependencies.
Metrics are best-effort: a failed insert is logged once per minute and never
breaks the job it observes.

Spark's Kafka source does NOT commit offsets to Kafka consumer groups (offsets
live in the checkpoint), so group-lag tools cannot see Spark lag. The
listener therefore derives lag from each progress event's source offsets:
lag = sum(latestOffset - endOffset) over partitions = records available in
Kafka but not yet processed by this query.
"""

import base64
import json
import os
import sys
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen

_last_error = [0.0]


def clickhouse_url() -> str:
    return os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")


def insert_rows(table: str, rows, timeout: float = 5.0) -> bool:
    """INSERT rows (list of dicts) as JSONEachRow; True on success."""
    if not rows:
        return True
    body = "\n".join(json.dumps(r, default=str) for r in rows).encode("utf-8")
    user = os.getenv("CLICKHOUSE_USER", "gdelt")
    password = os.getenv("CLICKHOUSE_PASSWORD", "gdelt")
    auth = base64.b64encode("{}:{}".format(user, password).encode()).decode()
    req = Request(
        "{}/?query={}".format(clickhouse_url(),
                              "INSERT%20INTO%20{}%20FORMAT%20JSONEachRow".format(table)),
        data=body, method="POST",
        headers={"Authorization": "Basic " + auth},
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            resp.read()
        return True
    except Exception as e:  # noqa: BLE001 — metrics must never kill a job
        if time.time() - _last_error[0] > 60:
            _last_error[0] = time.time()
            print("[metrics] insert into {} failed: {}".format(table, e),
                  file=sys.stderr, flush=True)
        return False


def now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _offsets_total(js) -> int:
    if not js:
        return 0
    try:
        data = json.loads(js) if isinstance(js, str) else js
    except ValueError:
        return 0
    return sum(int(v) for parts in data.values() for v in parts.values())


def progress_row(p) -> dict:
    """Flatten a PySpark StreamingQueryProgress into a stream_progress row."""
    lag = 0
    for s in p.sources:
        latest = getattr(s, "latestOffset", None)
        if latest:
            lag += max(0, _offsets_total(latest) - _offsets_total(s.endOffset))
    state_rows = sum(op.numRowsTotal for op in p.stateOperators)
    state_mem = sum(op.memoryUsedBytes for op in p.stateOperators)
    trigger_ms = int((p.durationMs or {}).get("triggerExecution", 0))
    return {
        "ts": now_str(),
        "query": p.name or "",
        "batch_id": int(p.batchId),
        "num_input_rows": int(p.numInputRows or 0),
        "input_rows_per_sec": float(p.inputRowsPerSecond or 0.0),
        "processed_rows_per_sec": float(p.processedRowsPerSecond or 0.0),
        "trigger_ms": trigger_ms,
        "kafka_lag": int(lag),
        "state_rows": int(state_rows),
        "state_memory_bytes": int(state_mem),
        "executors": int(os.getenv("SPARK_EXECUTOR_INSTANCES", "0") or 0),
    }


def make_progress_listener(prefix: str = "gdelt-"):
    """StreamingQueryListener writing every progress event to ClickHouse and
    echoing a one-line summary (the W5 `[gold:src]` log line)."""
    from pyspark.sql.streaming import StreamingQueryListener

    enabled = os.getenv("METRICS_ENABLED", "1") != "0"

    class ProgressToClickHouse(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            p = event.progress
            if not (p.name or "").startswith(prefix):
                return
            row = progress_row(p)
            # Prefix format is parsed by report_week5.SRC_LINE and the K8s
            # experiment scripts — append new fields at the end only.
            print("[progress] query={query} batch={batch_id} input={num_input_rows} "
                  "rate={processed_rows_per_sec:.0f}/s lag={kafka_lag} "
                  "state_rows={state_rows} trigger_ms={trigger_ms} ts={ts}".format(**row),
                  flush=True)
            if enabled:
                insert_rows("gdelt.stream_progress", [row])

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            pass

    return ProgressToClickHouse()
