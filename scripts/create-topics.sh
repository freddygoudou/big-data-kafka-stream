#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${1:-localhost:9092}"

topics=(
  text-input
  text-clean
  text-dead-letter
  weather-data
  station-averages
  clicks
  click-counts
)

for topic in "${topics[@]}"; do
  docker exec kafka kafka-topics \
    --create --if-not-exists \
    --topic "$topic" \
    --bootstrap-server "$BOOTSTRAP" \
    --partitions 1 \
    --replication-factor 1
  echo "Topic $topic OK"
done

echo "Tous les topics sont prêts."
