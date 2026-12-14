#!/usr/bin/env bash
# Open the UIs on the laptop (Ctrl-C to close):
#   Grafana     http://localhost:3000   (anonymous viewer; admin / GRAFANA_ADMIN_PASSWORD)
#   ClickHouse  http://localhost:18123  (user gdelt / CLICKHOUSE_PASSWORD)
# 18123 avoids clashing with a docker-compose ClickHouse on 8123.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
kc port-forward svc/grafana 3000:3000 >/dev/null &
P1=$!
kc port-forward svc/clickhouse 18123:8123 >/dev/null &
P2=$!
trap 'kill $P1 $P2 2>/dev/null || true' EXIT INT TERM
log "Grafana http://localhost:3000   ClickHouse http://localhost:18123  (Ctrl-C to stop)"
wait
