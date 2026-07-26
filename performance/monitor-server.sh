#!/usr/bin/env bash
set -euo pipefail

duration=${1:-600}
interval=${2:-10}
deadline=$((SECONDS + duration))

echo "timestamp,load1,mem_available_kb,orders,pg_connections,pg_active,outbox_pending,outbox_dead"
while ((SECONDS < deadline)); do
  timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  load1=$(cut -d' ' -f1 /proc/loadavg)
  mem_available=$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)
  database=$(docker compose exec -T postgres psql -U workorder -d workorders -At -F, -c "
    SELECT
      (SELECT count(*) FROM work_orders),
      (SELECT count(*) FROM pg_stat_activity WHERE datname='workorders'),
      (SELECT count(*) FROM pg_stat_activity WHERE datname='workorders' AND state='active'),
      (SELECT count(*) FROM outbox_events WHERE status IN ('pending','processing')),
      (SELECT count(*) FROM outbox_events WHERE status='dead');")
  echo "$timestamp,$load1,$mem_available,$database"
  docker stats --no-stream --format "$timestamp,{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.NetIO}},{{.BlockIO}}"
  sleep "$interval"
done
