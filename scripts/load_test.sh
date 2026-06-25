#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:18081}"
TOTAL="${TOTAL:-30}"
CONCURRENCY="${CONCURRENCY:-5}"
EMAIL="${EMAIL:-load_$(date +%s)@example.com}"
PASSWORD="${PASSWORD:-DemoPass123}"
TMP_DIR="${TMP_DIR:-./work/load-test}"

mkdir -p "$TMP_DIR"
RESULTS="$TMP_DIR/results_$(date +%s).tsv"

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
if [[ -z "$TOKEN" || "$TOKEN" == "null" ]]; then
  echo "failed to obtain token" >&2
  exit 1
fi

run_one() {
  local n="$1"
  local start end body code task_id
  start="$(now_ms)"
  body="$(curl -sS -w $'\nHTTP_STATUS=%{http_code}' -X POST "$BASE_URL/api/v1/memes" \
    -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"prompt\":\"load test meme $n: Kafka Redis MySQL OpenRouter\",\"style\":\"load-test\"}")"
  end="$(now_ms)"
  code="$(printf '%s\n' "$body" | awk -F= '/HTTP_STATUS/{print $2}')"
  task_id="$(printf '%s\n' "$body" | sed '/HTTP_STATUS=/d' | jq -r '.task_id // empty' 2>/dev/null || true)"
  printf '%s\t%s\t%s\t%s\n' "$n" "$code" "$((end-start))" "$task_id"
}

now_ms() {
  local value
  value="$(date +%s%3N 2>/dev/null || true)"
  if [[ "$value" =~ ^[0-9]+$ ]]; then
    printf '%s\n' "$value"
    return
  fi
  perl -MTime::HiRes=time -e 'printf "%.0f\n", time() * 1000'
}

export BASE_URL TOKEN
export -f run_one now_ms

seq 1 "$TOTAL" | xargs -I{} -P "$CONCURRENCY" bash -c 'run_one "$@"' _ {} | tee "$RESULTS"

accepted="$(awk '$2 == 202 {count++} END {print count+0}' "$RESULTS")"
rejected="$(awk '$2 != 202 {count++} END {print count+0}' "$RESULTS")"
avg_ms="$(awk '{sum+=$3; count++} END {if (count==0) print 0; else printf "%.2f", sum/count}' "$RESULTS")"
p95_ms="$(awk '{print $3}' "$RESULTS" | sort -n | awk -v total="$TOTAL" 'BEGIN{idx=int(total*0.95); if (idx<1) idx=1} NR==idx{print; found=1} END{if(!found) print 0}')"

echo
echo "summary:"
echo "  base_url=$BASE_URL"
echo "  email=$EMAIL"
echo "  total=$TOTAL"
echo "  concurrency=$CONCURRENCY"
echo "  accepted=$accepted"
echo "  rejected=$rejected"
echo "  avg_create_latency_ms=$avg_ms"
echo "  p95_create_latency_ms=$p95_ms"
echo "  raw_results=$RESULTS"
