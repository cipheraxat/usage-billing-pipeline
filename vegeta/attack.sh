#!/usr/bin/env bash
# Load test the billing pipeline by publishing events to Kafka.
# Requires: vegeta (https://github.com/tsenart/vegeta), jq, kafkacat/kcat
#
# Usage: ./vegeta/attack.sh [rate] [duration]
#   rate      — requests per second (default: 5000)
#   duration  — test duration (default: 30s)

set -euo pipefail

RATE="${1:-5000}"
DURATION="${2:-30s}"
KAFKA_BROKER="${KAFKA_BROKER:-localhost:9092}"
TOPIC="${KAFKA_TOPIC:-usage-events}"

echo "==> Generating ${RATE} events/sec for ${DURATION}"
echo "==> Target: Kafka broker=${KAFKA_BROKER} topic=${TOPIC}"

# Generate a stream of usage events and pipe to kcat
seq 1 $((RATE * ${DURATION%s})) | while read -r i; do
  cat <<EOF
{"event_id":"load-test-${i}-$(date +%s%N)","user_id":"user-$((RANDOM % 100))","event_type":"api_call","quantity":$((RANDOM % 10 + 1)),"timestamp":$(date +%s000)}
EOF
done | kcat -P -b "${KAFKA_BROKER}" -t "${TOPIC}" -K:

echo "==> Load test complete. Check metrics at http://localhost:2112/metrics"
echo "==> Check health at http://localhost:8081/healthz"
