#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
IMAGE=${K6_IMAGE:-grafana/k6:0.55.0}
SCENARIO=${1:-create}

if [[ ! -f "$ROOT/performance/k6/$SCENARIO.js" ]]; then
  echo "unknown scenario: $SCENARIO" >&2
  exit 1
fi

mkdir -p "$ROOT/performance/results"
docker compose -f "$ROOT/docker-compose.yml" up --build -d --wait
docker run --rm --network host \
  --user "$(id -u):$(id -g)" \
  -e BASE_URL="${BASE_URL:-http://127.0.0.1:8088}" \
  -e RATE="${RATE:-100}" \
  -e VUS="${VUS:-20}" \
  -e DURATION="${DURATION:-30s}" \
  -e HOLD_DURATION="${HOLD_DURATION:-5m}" \
  -e PRE_ALLOCATED_VUS="${PRE_ALLOCATED_VUS:-20}" \
  -e MAX_VUS="${MAX_VUS:-100}" \
  -v "$ROOT/performance:/work" \
  "$IMAGE" run --summary-export="/work/results/$SCENARIO-summary.json" "/work/k6/$SCENARIO.js"

pending=$(docker compose -f "$ROOT/docker-compose.yml" exec -T postgres \
  psql -U workorder -d workorders -Atc "SELECT count(*) FROM outbox_events WHERE status <> 'published';")
echo "outbox_not_published_after_test=$pending"
