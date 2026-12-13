#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/home/ubuntu/kafka}"
BOOTSTRAP="${BOOTSTRAP_SERVERS:-localhost:9092}"
CSV_FILE="${CSV_FILE:-data/orders.csv}"
OFFSET_FILE="${OFFSET_FILE:-.orders_csv.offset}"
MODE="watch"
FROM_START=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --once)
      MODE="once"
      shift
      ;;
    --from-start)
      FROM_START=true
      shift
      ;;
    *)
      echo "Usage: $0 [--once] [--from-start]" >&2
      exit 2
      ;;
  esac
done

if [[ "$FROM_START" == true ]]; then
  OFFSET=1
elif [[ -f "$OFFSET_FILE" ]]; then
  OFFSET=$(cat "$OFFSET_FILE")
else
  OFFSET=1
fi

publish_pending_rows() {
  local line_count
  line_count=$(wc -l < "$CSV_FILE")

  if (( line_count < OFFSET )); then
    echo "CSV appears truncated. Resetting offset to line 1."
    OFFSET=1
  fi

  if (( line_count > OFFSET )); then
    echo "Publishing CSV lines $((OFFSET + 1)) through $line_count"

    sed -n "$((OFFSET + 1)),${line_count}p" "$CSV_FILE" |
      "$KAFKA_HOME/bin/kafka-console-producer.sh" \
        --bootstrap-server "$BOOTSTRAP" \
        --topic orders_raw \
        --property parse.key=false

    OFFSET=$line_count
    echo "$OFFSET" > "$OFFSET_FILE"
  else
    echo "No new CSV rows."
  fi
}

publish_pending_rows

if [[ "$MODE" == "once" ]]; then
  exit 0
fi

echo "Watching $CSV_FILE for appended rows. Press Ctrl+C to stop."
while true; do
  sleep 1
  publish_pending_rows
 done
