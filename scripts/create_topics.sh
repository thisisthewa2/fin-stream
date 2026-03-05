#!/usr/bin/env bash
set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-fin-stream-kafka-1}"
BOOTSTRAP="localhost:9092"

echo ">>> Creating Kafka topics..."

docker exec "$KAFKA_CONTAINER" kafka-topics \
  --create --if-not-exists \
  --bootstrap-server "$BOOTSTRAP" \
  --topic stock-realtime \
  --partitions 10 \
  --replication-factor 1 \
  --config retention.ms=86400000

docker exec "$KAFKA_CONTAINER" kafka-topics \
  --create --if-not-exists \
  --bootstrap-server "$BOOTSTRAP" \
  --topic stock-alerts \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=3600000

docker exec "$KAFKA_CONTAINER" kafka-topics \
  --create --if-not-exists \
  --bootstrap-server "$BOOTSTRAP" \
  --topic stock-aggregated \
  --partitions 10 \
  --replication-factor 1 \
  --config retention.ms=86400000

echo ">>> Topics created. Listing:"
docker exec "$KAFKA_CONTAINER" kafka-topics --list --bootstrap-server "$BOOTSTRAP"
