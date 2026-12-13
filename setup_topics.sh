#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-/home/ubuntu/kafka}"
BOOTSTRAP="${BOOTSTRAP_SERVERS:-localhost:9092}"

for topic in orders_raw orders_clean orders_quarantine; do
  "$KAFKA_HOME/bin/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$topic" \
    --partitions 2 --replication-factor 1
done

"$KAFKA_HOME/bin/kafka-topics.sh" \
  --bootstrap-server "$BOOTSTRAP" --list
