# ClusterGuard AI — Requirements

ENSA Fès, 3IACN, Big Data Analytics. Defense: Thursday 2026-12-10 (morning). Freeze: Wednesday 2026-12-09, 18:00.

## 1. Goal

An AIOps platform that monitors a real local Big Data cluster (HDFS, YARN, Spark, Kafka) running in Docker, streams its metrics through Kafka and Spark Structured Streaming, detects anomalies with Isolation Forest, compares it with a rule-based baseline, persists everything in MongoDB and shows it live in Streamlit.

## 2. Functional requirements

| ID | Requirement |
|----|-------------|
| F1 | Run a monitored cluster: 1 NameNode, 2 DataNodes (replication 2), 1 ResourceManager, 1 NodeManager, 1 Spark master, 2 Spark workers. |
| F2 | Run a reproducible background workload: periodic HDFS writes/reads, a periodic PySpark job writing Parquet to HDFS, optional MapReduce `pi` on YARN, and a Kafka producer/consumer pair. |
| F3 | A Python collector polls every 5 s: Docker container stats, NameNode JMX, YARN REST, Spark master JSON, Kafka consumer-group lag. |
| F4 | The collector publishes one JSON event per metric to Kafka topic `cg.metrics.raw` (schema in ARCHITECTURE.md §4). |
| F5 | Spark Structured Streaming aggregates raw events into sliding windows (30 s window, 10 s slide, 15 s watermark) and publishes features to `cg.features`. |
| F6 | A detector service builds one cluster-level feature vector per window and scores it with (a) static rules and (b) Isolation Forest. |
| F7 | Windows, scores, rule hits, incidents and experiment ground truth are persisted in MongoDB. |
| F8 | Consecutive anomalous windows are merged into incidents with a type, severity, start/end time and top contributing features. |
| F9 | A scenario runner injects the 3 incidents (DataNode stop, Spark worker CPU overload, Kafka consumer lag), always restores the cluster and records ground truth. |
| F10 | A Streamlit dashboard shows cluster health, live metrics, anomaly scores, rule alerts and incidents. |
| F11 | An offline evaluation script computes detection metrics for both detectors on a held-out test run. |

## 3. Non-functional requirements

| ID | Requirement |
|----|-------------|
| N1 | Whole stack starts with `docker compose up -d` and fits in the 8 GB Docker VM. Target: < 5 GB used at idle. |
| N2 | Reuse validated versions: Hadoop 3.4.3, Spark 3.5.5, Confluent 7.5.0 (ZooKeeper mode), MongoDB 8. |
| N3 | Isolation: dedicated compose project `clusterguard`, `cg-` container names, `clusterguard_*` network and volumes. Previous labs are never modified. |
| N4 | Host ports bound to `127.0.0.1` only. Credentials live in `.env` (git-ignored); `.env.example` is versioned. |
| N5 | Fault injection only targets an allow-list of project containers, is bounded in time and is always reverted. |
| N6 | No Kubernetes, no cloud, no paid API. |
| N7 | End-to-end detection latency (injection → incident in MongoDB) under 90 s for the DataNode and CPU scenarios. |

## 4. Out of scope

High availability, security hardening beyond lab level (Docker socket is mounted read-only into the collector), multi-host deployment, deep-learning models, automatic remediation.

## 5. Acceptance criteria (project level)

1. Live demo: inject each of the 3 scenarios and see it on the dashboard, then see the cluster recover.
2. Evaluation table for rules vs. Isolation Forest computed on a test run never used for training or calibration. Results are reported as measured, including cases where rules win.
3. Repository reproducible from a clean clone with the README steps.
