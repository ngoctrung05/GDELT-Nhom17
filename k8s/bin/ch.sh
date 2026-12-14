#!/usr/bin/env bash
# ClickHouse client inside the cluster.
#   k8s/bin/ch.sh "SELECT count() FROM gdelt.gold_country_agg FINAL"
#   k8s/bin/ch.sh < some.sql            (multi-statement file)
#   k8s/bin/ch.sh                        (interactive prompt)
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
if [[ $# -gt 0 ]]; then
  kc exec clickhouse-0 -- clickhouse-client --format PrettyCompactMonoBlock --query "$*"
elif [[ ! -t 0 ]]; then
  kc exec -i clickhouse-0 -- clickhouse-client --multiquery
else
  kc exec -it clickhouse-0 -- clickhouse-client
fi
