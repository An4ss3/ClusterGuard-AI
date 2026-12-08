# ClusterGuard AI — Architecture

## 1. Overview

```
                    ┌──────────── monitored cluster (Docker, network clusterguard_net) ────────────┐
                    │ HDFS: namenode, datanode1, datanode2 (repl=2)    YARN: resourcemanager, nodemanager │
                    │ Spark standalone: spark-master, spark-worker-1, spark-worker-2                      │
                    │ Workloads: hdfs-workload (put/get + MapReduce pi), spark-workload (PySpark→Parquet)│
                    │            kafka-producer / kafka-consumer (Phase 1, scenario 3 target)            │
                    └───────────────┬────────────────────────────────────────────────────────────────────┘
       Docker API (ro socket),      │ NameNode JMX, YARN REST, Spark JSON, Kafka admin API
                                    ▼
                         collector (Python, every 5 s)
                                    │ JSON, topic cg.metrics.raw
                                    ▼
                    Kafka 7.5.0 (+ ZooKeeper)  ◄──────────────┐
                                    │                         │ topic cg.features
                                    ▼                         │
          Spark Structured Streaming (on the same Spark cluster)
          sliding windows 30 s / slide 10 s / watermark 15 s
                                    │
                                    ▼
                      detector (Python): rules + Isolation Forest
                                    │
                                    ▼
                             MongoDB 8 (clusterguard db)
                                    │
                                    ▼
                         Streamlit dashboard (:8501)
```

The monitored Spark cluster also runs the streaming job. This is intentional: it keeps the stack small, and the streaming job is itself a monitored workload. Scenario 2 overloads only `spark-worker-1`, so the job keeps running on `spark-worker-2`.

## 2. Decisions

| Decision | Choice | Reason |
|----------|--------|--------|
| Versions | Hadoop 3.4.3, Spark 3.5.5, Confluent 7.5.0 + ZooKeeper, MongoDB 8 | Validated in the labs, images already local. |
| Spark ↔ HDFS | Spark 3.5.5 bundles the Hadoop 3.3.4 client | Wire-compatible with HDFS 3.4.x (checked by the Phase 0 workload). |
| Spark ↔ Kafka | `spark-sql-kafka-0-10_2.12:3.5.5` downloaded with `--packages`, cached in volume `clusterguard_ivy` | Matches Spark/Scala version; Kafka 3.5 (CP 7.5) is supported by the 3.4.1 client in the connector. |
| ML location | Separate Python detector consuming `cg.features` | Keeps stock Spark image (Python 3.8). Uses a current scikit-learn on Python 3.11. |
| Hadoop config | XML files from the lab, plus fast dead-node detection and small YARN memory | DataNode death detected in about 60 s instead of 10.5 min. |
| Isolation | Compose project `clusterguard`, containers `cg-*`, network `clusterguard_net`, volumes `clusterguard_*` | Previous lab containers and volumes are never touched. |
| Host ports | Bound to 127.0.0.1, configurable in `.env`; Spark UI on 8090 (8080 is used by a host process) | Avoids exposure and conflicts. |
| Resources | Per-container memory limits and JVM heaps; Spark workers limited to 2 CPUs each | Fits the 8 GB Docker VM; a CPU limit makes "overload" measurable as % of limit. |
| Lighter mode | `docker compose stop nodemanager resourcemanager hdfs-workload` (YARN not needed for scenarios) | Fallback if host RAM is short. |

## 3. Metric sources (collector, 5 s period)

| Source | Endpoint | Metrics (examples) |
|--------|----------|--------------------|
| Docker | Engine API through `cg-docker-proxy` (HAProxy allow-list: GET `/containers/json` and `/containers/{id}/stats?stream=false` only; inspect is denied because it exposes `Env`; CPU limit read from label `cg.cpu_limit`; internal network `clusterguard_dockerapi`, no host port) | `cpu_pct` (% of one core, as `docker stats`), `cpu_limit_pct` (% of the container CPU limit), `mem_mb`, `mem_pct`, `net_rx_kbps`, `net_tx_kbps`, `blk_read_kbps`, `blk_write_kbps`, `pids`, `restart_count`, `up`, `paused`, `healthy` for every container of the project (except those labelled `cg.monitor=false`) |
| HDFS | NameNode JMX `FSNamesystem` and `NameNodeInfo` (LiveNodes/DeadNodes); DataNode JMX `DataNodeActivity` | entity `namenode`: `live_datanodes`, `dead_datanodes`, `stale_datanodes`, `under_replicated_blocks`, `missing_blocks`, `corrupt_blocks`, `blocks_total`, `files_total`, `capacity_used_pct`, ...; entity `datanodeN` (NameNode view): `nn_live`, `nn_last_contact_s`, `nn_num_blocks`; entity `datanodeN` (own JMX): `write_kbps`, `read_kbps`, `blocks_written_per_s` |
| YARN | `http://resourcemanager:8088/ws/v1/cluster/metrics` (skipped when `CG_YARN_ENABLED=false`) | `active_nodes`, `lost_nodes`, `unhealthy_nodes`, `apps_running`, `apps_pending`, `apps_failed`, `allocated_mb`, `available_mb`, vcores |
| Spark | master `/json/` and each worker `:8081/json/` | master: `alive_workers`, `registered_workers`, `cores_total/used/free`, `memory_used_mb`, `active_apps`, `waiting_apps`; worker: `cores_used`, `memory_used_mb`, `executors`, `heartbeat_age_s`, `master_alive_state` |
| Kafka | `end_offsets()` vs group `committed()` offsets (kafka-python, the collector never joins the groups) | entity `<group>/<topic>`: `lag`, `lag_max_partition`, `end_offset_total`, `committed_total`, `produce_rate`, `consume_rate`; groups `cg-workload-consumer` (scenario 3) and `cg-mongo-writer` (pipeline self-monitoring) |
| Collector | itself | `cycle_ms`, `events`, `failed_targets`, `dropped_events_total` |

Every scrape target also emits `endpoint_up` (1/0) and `scrape_ms` with a `status` field: `ok`; `unavailable` or `timeout` (the service is down or not answering); `http_error`, `malformed` or `collector_error` (the service answered but collection failed). A metric that could not be measured is **absent** from the stream, never 0. Rates need two samples and are absent after a restart or counter reset. All events of one cycle carry the same timestamp, aligned on multiples of 5 s (UTC), so a 30 s window normally holds exactly 6 samples.

Counters are converted to rates in the collector. Measured volume: about 396 series, i.e. 396 events per 5 s cycle (79 events/s).

## 4. Kafka topics and schema

| Topic | Partitions | Retention | Key | Producer → Consumer |
|-------|-----------|-----------|-----|---------------------|
| `cg.metrics.raw` | 3 | 24 h | `entity` | collector → Spark streaming |
| `cg.features` | 1 | 24 h | `feature_id` | Spark streaming → writer (MongoDB), detector (Phase 2) |
| `cg.workload.events` | 3 | 6 h | random | kafka-producer → kafka-consumer (lag scenario) |

Auto topic creation is disabled; `kafka-init` creates the topics.

`cg.metrics.raw` event (`cg.metric.v1`):

```json
{"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:40.000Z", "ts_ms": 1796651740000, "source": "hdfs",
 "entity": "namenode", "metric": "live_datanodes", "value": 2.0, "unit": "count", "seq": 28}
{"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:35.000Z", "ts_ms": 1796651735000, "source": "hdfs",
 "entity": "namenode", "metric": "endpoint_up", "value": 1.0, "unit": "bool", "status": "ok", "seq": 27}
```

`cg.features` event (`cg.feature.v1`), one per (window, source, entity, metric):

```json
{"schema": "cg.feature.v1", "feature_id": "1796651820000|docker|cg-spark-worker-1|cpu_pct",
 "window_id": "w30s10-20261207T135700Z", "window_start": "2026-12-07T13:57:00.000Z", "window_end": "2026-12-07T13:57:30.000Z",
 "window_start_ms": 1796651820000, "source": "docker", "entity": "cg-spark-worker-1", "metric": "cpu_pct",
 "unit": "percent_core", "avg": 23.65, "min": 0.38, "max": 51.13, "std": 25.34, "first": 0.50, "last": 44.85,
 "change": 44.36, "count": 6, "expected_count": 6, "completeness": 1.0,
 "last_event_ts": "2026-12-07T13:57:25.000Z", "processed_at": "2026-12-07T13:58:00.006Z"}
```

`feature_id = "<window_start_ms>|<source>|<entity>|<metric>"` is the stable identifier used as MongoDB `_id`. `std` is `null` (not 0) when a window holds a single sample. Invalid raw records (bad JSON, wrong schema/type, missing value, timestamp more than 60 s in the future or more than 1 h in the past relative to the Kafka append time) are counted as `pipeline/cg-streaming/invalid_events`; the timestamp bounds stop a bogus future timestamp from moving the watermark forward.


## 5. Streaming aggregation

- Job `streaming/aggregate.py` (container `cg-streaming`, client-mode driver, executors on the monitored Spark workers).
- Input `cg.metrics.raw`, explicit schema, event time = `ts_ms`.
- `withWatermark(event_time, "15 seconds")`, `groupBy(window(event_time, "30 seconds", "10 seconds"), source, entity, metric)` → `avg, min, max, stddev_samp, count, min_by/max_by(value, event_time)` (first/last), `change = last - first`, `completeness = count / 6`.
- Output mode `append`, trigger 10 s, Kafka sink `cg.features`, checkpoint `/opt/cg/checkpoints/aggregate-v1` in the shared volume `clusterguard_spark_ckpt` (local volume, not HDFS, so that the HDFS incident does not stall the monitoring pipeline).
- Resources: `spark.cores.max=2`, `spark.executor.cores=1`, executor 512 MB (one executor per worker). The continuous workload also has `cores.max=2`, so each application gets exactly half of the 4 cores and neither can starve the other.
- Latency (measured, see docs/PHASE1_VERIFICATION.md). The watermark used in batch *n* is `max_event_time(n-1) - 15 s`, so a window `[s, s+30)` is emitted in the first batch after an event with `ts >= s + 45 s` has been seen: about 30 s after window end (p50 30.0 s at Spark, 31.5 s at the first MongoDB write). Metric change → first window containing it in MongoDB: about 31–60 s. Metric change → window whose **average** reflects it: up to about 60–90 s. The pipeline is near-real-time, not instantaneous.
- Raw events stay in Kafka (24 h) and in the MongoDB time-series collection (48 h), so Phase 2 rules can react to availability events (`up`, `endpoint_up`) with a few seconds of delay instead of waiting for window completion.

## 6. Detection

The detector groups features by `window_start` and builds one cluster-level vector per window (about 40 numeric features: per-container `cpu_pct.avg/max`, `mem_pct.avg`, HDFS `live_datanodes.min`, `under_replicated_blocks.max`, Spark `alive_workers.min`, Kafka `consumer_lag.max` and lag slope, YARN `active_nodes.min`, ...). Missing values (container down) become explicit values (`up=0`, CPU 0) rather than gaps.

- Rules (baseline, see EXPERIMENTAL_PROTOCOL.md §4) produce alerts with a type.
- Isolation Forest (scikit-learn, `StandardScaler` + `IsolationForest(n_estimators=200, max_samples=256, random_state=42)`) produces a score. The threshold comes from the calibration run.
- Incident builder: two or more consecutive anomalous windows open an incident. Two consecutive normal windows close it. The incident type is taken from the rule that fired; otherwise it is `unknown`, with the top 3 features by deviation (|z-score|).

### 6.1 Implementation (Phase 2)

`cg-detector` (`app/cg/detector.py`) uses the frozen artifacts in `models/if-v1/` (manifest versioned in Git, `models.joblib` rebuilt by `scripts/train_model.py`). Window path: `cg.features` → rules R1–R7 + three subsystem Isolation Forests (compute, hdfs, kafka) → `detections`. Fast path: `cg.metrics.raw` → availability rules (container up, live DataNodes, alive workers, endpoint unavailable) with no window wait. Both paths feed one incident per subsystem (`incidents`, method rule / ml / both). The same `DetectorCore` (`app/cg/detection.py`) is replayed offline by `scripts/evaluate.py`. Results: `docs/PHASE2_ML_VERIFICATION.md`.

### 6.2 Dashboard (Phase 4)

`cg-dashboard` (Streamlit + Plotly, `dashboard/`) reads MongoDB with the **read-only** user `cg_dash`. It uses bounded, indexed queries (raw `metrics` for the last 30 s, `features`/`detections` for a selected time range up to 3 h, the 200 latest `incidents`) cached for 5–10 s. It has no Docker socket and no control actions: incidents are injected only with `scripts/inject.py` / `scripts/demo.ps1`. REPLAY mode reads the versioned artifacts in `results/` (test-01) and runs without the cluster. Port `127.0.0.1:8501` only.

## 7. MongoDB data model (database `clusterguard`)

| Collection | Content | Indexes |
|------------|---------|---------|
| `metrics` | Raw measurements: **time-series collection** (`timeField ts`, `metaField meta{source,entity,metric,unit}`, `value`, `status`, `seq`), TTL 48 h, about 8 MB on disk per hour of data. Delivery is at-least-once (time-series collections have no unique index); exports dedupe on (ts, source, entity, metric) | `{meta.entity:1, meta.metric:1, ts:-1}` |
| `features` | One doc per feature row, `_id = feature_id`, idempotent upsert, `delivery_count` counts re-deliveries, `quality{complete, std_defined}`, `kafka{partition, offset}`, `first_written_at`. TTL 14 days | `{window_start:1}` TTL, `{entity:1, metric:1, window_start:-1}`, `{source:1, window_start:-1}` |
| `injections` | Ground truth for every injection: `scenario`, `target`, `params`, `t_inject`, `t_restore`, `t_recovered`, `status` (active / restored / interrupted), probe observations | `{t_inject:-1}`, `{status:1}` |
| `windows` | One doc per window: `window_start`, `features{}`, `rules[]`, `if_score`, `if_anomaly`, `rule_anomaly`, `model_version` | `{window_start:1}` unique |
| `incidents` | One per subsystem episode (`_id` = `<subsystem>|<start_ms>`): `status` open/resolved, `start`, `detected_at`, `first_fast_at`, `first_rule_at`, `first_ml_at`, `method` (rule/ml/both), `severity`, `rules`, `types`, `targets`, `ml{max_score, threshold, top_features}`, `observed`, `probable_cause`, `recommendation`, `resolved_at` | `{start:-1}`, `{status:1}`, `{subsystem:1,status:1}` |
| `experiments` | `run_id`, `split` (train/calib/test/dryrun), `run_start`, `run_end`, `intensity_schedule`, `guard_violations`, `summary`; injections of a run are found in `injections` by `run_id` | `{run_id:1}` unique |
| `detections` | One doc per window (`_id` = window_start): rule hits, per-subsystem IF score/threshold/anomaly/streak, missing features, top z-scores, `available_at`, `processed_at`, model version. TTL 14 days | `{window_start:-1}` |
| `models` | `version`, `trained_on` (run_ids), `features[]`, `threshold`, `created_at`, artifact path | `{version:1}` unique |

Users: the root user (from `.env`) is used only for administration. The application user `cg_app` has `readWrite` on `clusterguard`.

## 8. Container inventory and resource budget

| Service | Image | Heap / limit | Host port |
|---------|-------|--------------|-----------|
| namenode | apache/hadoop:3.4.3 | 384 MB / 768 MB | 9870 |
| datanode1, datanode2 | apache/hadoop:3.4.3 | 256 MB / 512 MB | – |
| resourcemanager | apache/hadoop:3.4.3 | 384 MB / 768 MB | 8088 |
| nodemanager | apache/hadoop:3.4.3 | 256 MB + 1280 MB YARN / 1.75 GB | – |
| spark-master | apache/spark:3.5.5 | 256 MB / 512 MB | 8090 → 8080 |
| spark-worker-1, -2 | apache/spark:3.5.5 | 256 MB + 2 × 512 MB executors / 1.75 GB, 2 CPUs | – |
| zookeeper | cp-zookeeper:7.5.0 | 256 MB / 512 MB | – |
| kafka | cp-kafka:7.5.0 | 512 MB / 1 GB | 9094 |
| mongodb | mongo:8 | WT cache 256 MB / 768 MB | 27018 |
| hdfs-workload | apache/hadoop:3.4.3 | 512 MB | – |
| spark-workload | apache/spark:3.5.5 | driver 512 MB / 1 GB | – |
| streaming | apache/spark:3.5.5 | driver 512 MB / 1 GB | – |
| docker-proxy | haproxy:2.8-alpine | 64 MB, 0.25 CPU, read-only FS, no capabilities | – |
| collector | clusterguard/app:1 (python:3.11-slim) | 256 MB, 0.5 CPU | – |
| kafka-producer, kafka-consumer | clusterguard/app:1 | 128 MB, 0.25 CPU | – |
| writer | clusterguard/app:1 | 256 MB, 0.5 CPU | – |

Limits are upper bounds. Measured usage with the full Phase 1 pipeline: about 5.7–5.9 GiB in total (docs/PHASE1_VERIFICATION.md).
