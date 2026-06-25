#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:18081}"
COMPOSE="${COMPOSE:-docker compose}"
EMAIL="${EMAIL:-fault_$(date +%s)@example.com}"
PASSWORD="${PASSWORD:-DemoPass123}"

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing dependency: $1" >&2
    exit 1
  }
}

need curl
need jq
need docker

register_or_login() {
  local register
  register="$(curl -sS -X POST "$BASE_URL/api/v1/auth/register" \
    -H 'Content-Type: application/json' \
    -d "{\"email\":\"$EMAIL\",\"password\":\"$PASSWORD\"}" || true)"
  if printf '%s' "$register" | jq -e '.token' >/dev/null 2>&1; then
    printf '%s' "$register" | jq -r '.token'
    return
  fi
  curl -sS -X POST "$BASE_URL/api/v1/auth/login" \
    -H 'Content-Type: application/json' \
    -d "{\"email\":\"$EMAIL\",\"password\":\"$PASSWORD\"}" | jq -r '.token'
}

TOKEN="$(register_or_login)"

echo "1) stop worker to simulate slow/unavailable algorithm service"
$COMPOSE stop worker >/dev/null 2>&1 || true

echo "2) create backlog"
for n in 1 2 3 4 5; do
  curl -sS -X POST "$BASE_URL/api/v1/memes" \
    -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"prompt\":\"fault drill backlog $n\",\"style\":\"fault-drill\"}" | jq -c
done

echo "3) wait for degrade controller"
sleep 5
curl -sS -H "Authorization: Bearer $TOKEN" "$BASE_URL/api/v1/admin/system-status" | jq '.degrade'

echo "4) start worker and wait for recovery"
$COMPOSE up -d worker >/dev/null
for n in 1 2 3 4 5 6 7 8 9 10; do
  state="$(curl -sS -H "Authorization: Bearer $TOKEN" "$BASE_URL/api/v1/admin/system-status")"
  level="$(printf '%s' "$state" | jq -r '.degrade.level')"
  lag="$(printf '%s' "$state" | jq -r '.degrade.kafka_lag')"
  pending="$(printf '%s' "$state" | jq -r '.degrade.pending_tasks')"
  echo "poll=$n level=$level lag=$lag pending=$pending"
  [[ "$level" == "L0" ]] && break
  sleep 2
done

echo "5) final metrics snapshot"
curl -sS "$BASE_URL/metrics" | sed -n '1,80p'
