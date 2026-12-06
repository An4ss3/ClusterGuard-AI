#!/usr/bin/env bash
# Creates ClusterGuard topics (idempotent). Runs once in the kafka-init container.
set -euo pipefail
BS=kafka:29092

create() {
  kafka-topics --bootstrap-server "$BS" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 \
    --config retention.ms="$3"
}

create cg.metrics.raw     3 86400000   # 24 h
create cg.features        1 86400000   # 24 h
create cg.workload.events 3 21600000   # 6 h
create cg.smoke           1 3600000    # 1 h, smoke tests only

kafka-topics --bootstrap-server "$BS" --describe --topic 'cg\..*' | grep -E '^Topic' || true
echo "kafka-init: done"
