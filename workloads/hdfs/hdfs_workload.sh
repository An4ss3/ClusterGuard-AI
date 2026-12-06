#!/usr/bin/env bash
# Reproducible HDFS/YARN background workload.
# Every WORKLOAD_INTERVAL_S: write a ~16 MB file to HDFS (replication 2), read it back,
# delete old files. Every WORKLOAD_MR_EVERY iterations: run MapReduce pi on YARN.
set -u
INTERVAL=${WORKLOAD_INTERVAL_S:-60}
KEEP=${WORKLOAD_KEEP_FILES:-10}
MR_EVERY=${WORKLOAD_MR_EVERY:-10}
DIR=/clusterguard/workload/hdfs
EXAMPLES=/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.3.jar

log() { echo "$(date -u +%FT%TZ) hdfs-workload $*"; }

until hdfs dfs -mkdir -p "$DIR" 2>/dev/null; do log "waiting for HDFS"; sleep 5; done
log "started interval=${INTERVAL}s keep=${KEEP} mr_every=${MR_EVERY}"

i=0
while true; do
  i=$((i + 1))
  f="/tmp/cg_${i}.bin"
  name="$DIR/file_$(date -u +%Y%m%dT%H%M%S).bin"   # timestamp: retention stays correct across restarts
  t0=$(date +%s%N)
  head -c 16777216 /dev/urandom > "$f"
  if hdfs dfs -put -f "$f" "$name" 2>/tmp/err \
     && hdfs dfs -cat "$name" > /dev/null 2>>/tmp/err; then
    log "iter=$i put+get ok ms=$(( ($(date +%s%N) - t0) / 1000000 ))"
  else
    log "iter=$i put/get FAILED: $(tail -1 /tmp/err)"
  fi
  rm -f "$f"
  # retention
  hdfs dfs -ls -C "$DIR" 2>/dev/null | sort | head -n -"$KEEP" | xargs -r hdfs dfs -rm -skipTrash -f > /dev/null 2>&1
  if [ "$MR_EVERY" -gt 0 ] && [ $((i % MR_EVERY)) -eq 0 ]; then
    if timeout 300 yarn jar "$EXAMPLES" pi 2 1000 > /tmp/mr.log 2>&1; then
      log "iter=$i mapreduce pi ok: $(grep -m1 'Estimated value' /tmp/mr.log)"
    else
      log "iter=$i mapreduce pi FAILED: $(tail -1 /tmp/mr.log)"
    fi
  fi
  sleep "$INTERVAL"
done
