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
| Docker | Engine API via `/var/run/docker.sock` (read-only) | `cpu_pct` (of container CPU limit), `mem_mb`, `mem_pct`, `net_rx_kbps`, `net_tx_kbps`, `blk_read_kbps`, `blk_write_kbps`, `up` (1/0) for every `cg-*` container |
| HDFS | `http://namenode:9870/jmx` (FSNamesystem, FSNamesystemState, NameNodeActivity) | `live_datanodes`, `dead_datanodes`, `stale_datanodes`, `under_replicated_blocks`, `missing_blocks`, `capacity_used_pct`, `files_total`, `blocks_total` |
| YARN | `http://resourcemanager:8088/ws/v1/cluster/metrics` | `active_nodes`, `lost_nodes`, `unhealthy_nodes`, `apps_running`, `apps_pending`, `allocated_mb` |
| Spark | `http://spark-master:8080/json/` | `alive_workers`, `cores_total`, `cores_used`, `memory_used_mb`, `active_apps` |
| Kafka | Admin API on `kafka:29092` | `consumer_lag` per (group, topic), `end_offset_rate` (msgs/s), `broker_up` |
| Collector | itself | `scrape_ms`, `scrape_errors` per source |

Counters are converted to rates in the collector, so Spark only needs stateless aggregations.

## 4. Kafka topics and schema

| Topic | Partitions | Retention | Key | Producer → Consumer |
|-------|-----------|-----------|-----|---------------------|
| `cg.metrics.raw` | 3 | 24 h | `entity` | collector → Spark streaming |
| `cg.features` | 1 | 24 h | `window_start` | Spark streaming → detector |
| `cg.workload.events` | 3 | 6 h | random | kafka-producer → kafka-consumer (lag scenario) |

Auto topic creation is disabled; `kafka-init` creates the topics.

`cg.metrics.raw` event (`cg.metric.v1`):

```json
{"schema": "cg.metric.v1", "ts": "2026-12-07T10:00:05.123Z", "ts_ms": 1796637605123,
 "source": "hdfs", "entity": "cluster", "metric": "live_datanodes", "value": 2.0, "unit": "count"}
```

`cg.features` event (`cg.feature.v1`), one per (window, source, entity, metric):

```json
{"schema": "cg.feature.v1", "window_start": "2026-12-07T10:00:00Z", "window_end": "2026-12-07T10:00:30Z",
 "source": "docker", "entity": "cg-spark-worker-1", "metric": "cpu_pct",
 "avg": 41.2, "min": 30.1, "max": 55.0, "last": 50.3, "count": 6}
```

## 5. Streaming aggregation

- Input: `cg.metrics.raw`, parsed with an explicit schema, event time `ts`.
- `withWatermark("ts", "15 seconds")`, `groupBy(window(ts, "30 seconds", "10 seconds"), source, entity, metric)` → `avg, min, max, max_by(value, ts) as last, count`.
- Output mode `append` (each window emitted once after the watermark passes), trigger 10 s, sink Kafka `cg.features`, checkpoint in volume `clusterguard_spark_ckpt`.
- Expected latency from event to feature: window 30 s + watermark 15 s + trigger ≤ 10 s ≈ 55 s.
- Resources: `spark.cores.max=2`, executor 512 MB.

## 6. Detection

The detector groups features by `window_start` and builds one cluster-level vector per window (about 40 numeric features: per-container `cpu_pct.avg/max`, `mem_pct.avg`, HDFS `live_datanodes.min`, `under_replicated_blocks.max`, Spark `alive_workers.min`, Kafka `consumer_lag.max` and lag slope, YARN `active_nodes.min`, ...). Missing values (container down) become explicit values (`up=0`, CPU 0) rather than gaps.

- Rules (baseline, see EXPERIMENTAL_PROTOCOL.md §4) produce alerts with a type.
- Isolation Forest (scikit-learn, `StandardScaler` + `IsolationForest(n_estimators=200, max_samples=256, random_state=42)`) produces a score. The threshold comes from the calibration run.
- Incident builder: two or more consecutive anomalous windows open an incident. Two consecutive normal windows close it. The incident type is taken from the rule that fired; otherwise it is `unknown`, with the top 3 features by deviation (|z-score|).

## 7. MongoDB data model (database `clusterguard`)

| Collection | Content | Indexes |
|------------|---------|---------|
| `metrics` | Raw events (optional copy for dashboard charts) | `{ts:1}` TTL 48 h, `{entity:1, metric:1, ts:-1}` |
| `windows` | One doc per window: `window_start`, `features{}`, `rules[]`, `if_score`, `if_anomaly`, `rule_anomaly`, `model_version` | `{window_start:1}` unique |
| `incidents` | `start`, `end`, `status` (open/closed), `type`, `severity`, `detected_by` (rules/if/both), `top_features[]`, `window_count` | `{start:-1}`, `{status:1}` |
| `experiments` | Ground truth: `run_id`, `split` (train/calib/test), `run_start`, `run_end`, `injections[{scenario, target, t_inject, t_restore, params}]` | `{run_id:1}` unique |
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
| spark-worker-1, -2 | apache/spark:3.5.5 | 256 MB + 1 GB executors / 1.5 GB, 2 CPUs | – |
| zookeeper | cp-zookeeper:7.5.0 | 256 MB / 512 MB | – |
| kafka | cp-kafka:7.5.0 | 512 MB / 1 GB | 9094 |
| mongodb | mongo:8 | WT cache 256 MB / 768 MB | 27018 |
| hdfs-workload | apache/hadoop:3.4.3 | 512 MB | – |
| spark-workload | apache/spark:3.5.5 | driver 512 MB / 1 GB | – |

Limits are upper bounds. Measured idle usage is reported in the Phase 0 report.
