# ClusterGuard AI
### Intelligent Big Data Cluster Monitoring & Hybrid Anomaly Detection

[![tests](https://github.com/An4ss3/ClusterGuard-AI/actions/workflows/tests.yml/badge.svg)](https://github.com/An4ss3/ClusterGuard-AI/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.11%20(containers)%20%7C%203.13%20(host)-3776AB?logo=python&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-21%20containers-2496ED?logo=docker&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-3.4.3-66CCFF?logo=apachehadoop&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-3.5.5-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-Confluent%207.5.0-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-8-47A248?logo=mongodb&logoColor=white)
![scikit-learn](https://img.shields.io/badge/scikit--learn-1.9.1-F7931E?logo=scikitlearn&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B?logo=streamlit&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

ClusterGuard AI monitors a real Hadoop/YARN/Spark/Kafka cluster running in Docker, streams its metrics through Kafka and
Spark Structured Streaming, and detects incidents with a **hybrid detector**: deterministic rules (R1–R7 plus fast
availability rules) and three subsystem-specific **Isolation Forest** models. Detections and incidents are stored in MongoDB
and shown in a Streamlit dashboard that works on live telemetry or on a recorded experiment.

The detectors were evaluated on an independent, labelled test run with six controlled fault injections, after training and
threshold calibration on separate runs of normal traffic.

![ClusterGuard AI dashboard, LIVE overview with a healthy cluster](docs/images/dashboard-overview-live-healthy.png)

## Contents

[Project Overview](#project-overview) · [Problem Statement](#problem-statement) · [Key Features](#key-features) ·
[System Architecture](#system-architecture) · [Technology Stack](#technology-stack) ·
[Data Collection and Streaming Pipeline](#data-collection-and-streaming-pipeline) · [Machine Learning Approach](#machine-learning-approach) ·
[Hybrid Anomaly Detection](#hybrid-anomaly-detection) · [Controlled Fault Injection](#controlled-fault-injection) ·
[Experimental Methodology](#experimental-methodology) · [Experimental Results](#experimental-results) ·
[Dashboard Screenshots](#dashboard-screenshots) · [Getting Started](#getting-started) · [Configuration](#configuration) ·
[Running the Infrastructure](#running-the-infrastructure) · [Running Fault Injection Scenarios](#running-fault-injection-scenarios) ·
[LIVE and REPLAY Modes](#live-and-replay-modes) · [Reproducing the Experiments](#reproducing-the-experiments) · [Project Structure](#project-structure) · [Testing](#testing) ·
[Limitations](#limitations) · [Future Improvements](#future-improvements) · [License](#license) · [Author](#author)

## Project Overview

| | |
|---|---|
| Monitored cluster | HDFS (1 NameNode, 2 DataNodes, replication 2), YARN (1 ResourceManager, 1 NodeManager), Spark standalone (1 master, 2 workers), Kafka broker + ZooKeeper, 4 reproducible workloads |
| Monitoring pipeline | Collector (5 s) → Kafka → Spark Structured Streaming (30 s windows, 10 s slide, 15 s watermark) → MongoDB → detector → Streamlit |
| Detection | Rules R1–R7 on windows, fast availability rules on raw events, 3 Isolation Forest models (compute, HDFS, Kafka) |
| Deployment | One Docker Compose project: **21 permanent containers** plus a one-shot topic initialiser |
| Evaluation | `train-01` (training), `calib-03` (thresholds), `test-01` (6 injected incidents, evaluated once) |
| Context | Final project of the Big Data Analytics course (M356), 3IACN programme, ENSA Fès |

## Problem Statement

A Big Data cluster fails in two different ways:

- **Hard availability failures** (a DataNode or worker disappears, a container stops). The symptom is exact and a rule can
  detect it within seconds.
- **Gradual degradations** (a CPU-saturated Spark worker, a Kafka consumer falling behind). There is no single exact symptom,
  and a fixed threshold must trade false alarms against detection delay.

The project asks a measurable question: on the same cluster and the same incidents, what do deterministic rules and an
unsupervised anomaly detector each detect, how fast, and at what false-positive cost? It also checks whether combining them
helps. The monitoring pipeline is held to the same standard as the cluster: its own components are monitored too.

## Key Features

- **Real cluster, not simulated metrics.** HDFS, YARN, Spark and Kafka run as separate containers with CPU and memory limits
  and continuous workloads.
- **Streaming feature pipeline.** Spark Structured Streaming computes avg, min, max, std, first, last, change and
  completeness per series on event-time sliding windows. The writer is idempotent: features are upserted on a stable
  `feature_id`, and Kafka offsets are committed only after a successful MongoDB write.
- **Hybrid detection.** Rules R1–R7, a fast path on raw events (alerts in 2–5 s on availability failures) and three
  Isolation Forest models, merged into one incident per subsystem.
- **Automatic incident lifecycle.** Incidents open, collect signals (rule, ML or both), and resolve by themselves after two
  clear windows. Open incidents are reloaded after a detector restart, so a restart does not create duplicates.
- **Explainable alerts.** Each incident lists the rules that fired, the targets, the observed values, the Isolation Forest
  score and threshold, and the features that deviate most from training data (z-scores).
- **Pipeline self-monitoring.** The collector, Docker API proxy, streaming job, writer, detector and MongoDB are monitored
  (container state, writer consumer lag, collector cycle metrics, invalid events). Their failures are reported in a
  dedicated `monitoring` subsystem.
- **Controlled, reversible fault injection.** Three allow-listed scenarios with a hard duration cap, automatic restoration
  and ground truth recorded in MongoDB.
- **LIVE and REPLAY dashboard.** LIVE reads MongoDB with a read-only user. REPLAY plays back the recorded `test-01`
  experiment from versioned files, with no Docker and no database.
- **Least-privilege defaults.** Host ports bound to `127.0.0.1`. The Docker API is reached only through a GET-only HAProxy
  allow-list on an internal network (container inspect is denied because it exposes environment variables). The
  ClusterGuard Python containers run as non-root users with read-only file systems and no Linux capabilities.

## System Architecture

The diagram separates the **monitored infrastructure** (top) from the **monitoring pipeline** (bottom). Two components are
shared on purpose: the pipeline uses the monitored Kafka broker for its topics, and the streaming job runs its executors on
the monitored Spark workers. This keeps the stack small, and the monitoring job is itself a monitored workload.

```mermaid
flowchart TB
    subgraph INFRA["Monitored Big Data infrastructure: 14 containers"]
        direction LR
        HDFS["HDFS 3.4.3<br/>namenode, datanode1, datanode2"]
        YARN["YARN 3.4.3<br/>resourcemanager, nodemanager"]
        SPARK["Spark 3.5.5 standalone<br/>spark-master, spark-worker-1, spark-worker-2"]
        KAFKA["Kafka, Confluent 7.5.0<br/>kafka broker, zookeeper"]
        WL["Workloads<br/>hdfs-workload, spark-workload,<br/>kafka-producer, kafka-consumer"]
    end

    subgraph PIPE["Monitoring pipeline: 7 containers"]
        direction LR
        DP["docker-proxy<br/>GET-only Docker API"]
        COL["collector<br/>every 5 s"]
        TRAW{{"cg.metrics.raw"}}
        STR["streaming<br/>Spark Structured Streaming<br/>30 s window, 10 s slide, 15 s watermark"]
        TFEAT{{"cg.features"}}
        WR["writer<br/>idempotent upserts"]
        DET["detector<br/>rules + Isolation Forest"]
        MDB[("MongoDB 8")]
        DASH["dashboard<br/>Streamlit"]
        DP --> COL --> TRAW --> STR --> TFEAT
        TFEAT -- "window path" --> DET
        TRAW -- "fast path" --> DET
        TRAW --> WR
        TFEAT --> WR
        WR --> MDB
        DET --> MDB
        MDB -- "read-only user" --> DASH
    end

    INFRA -- "JMX, REST, JSON,<br/>consumer offsets" --> COL
```

| Group | Containers |
|---|---|
| HDFS | `cg-namenode`, `cg-datanode1`, `cg-datanode2` |
| YARN | `cg-resourcemanager`, `cg-nodemanager` |
| Spark | `cg-spark-master`, `cg-spark-worker-1`, `cg-spark-worker-2` (2 CPUs each) |
| Kafka | `cg-zookeeper`, `cg-kafka` |
| Workloads | `cg-hdfs-workload`, `cg-spark-workload`, `cg-kafka-producer`, `cg-kafka-consumer` |
| Monitoring pipeline | `cg-docker-proxy`, `cg-collector`, `cg-streaming`, `cg-writer`, `cg-detector`, `cg-mongodb`, `cg-dashboard` |
| One-shot / optional | `cg-kafka-init` (creates the topics, then exits), `cg-spark-client` (profile `tools`, smoke tests only) |

Detailed design, metric catalogue, schemas and resource budget: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Technology Stack

| Layer | Technology | Version | Role |
|---|---|---|---|
| Storage | Apache Hadoop HDFS | 3.4.3 | Monitored distributed file system |
| Resource management | Apache Hadoop YARN | 3.4.3 | Monitored resource manager (MapReduce workload) |
| Compute | Apache Spark standalone | 3.5.5 | Monitored compute cluster, also runs the streaming job |
| Streaming | Spark Structured Streaming + `spark-sql-kafka-0-10` | 3.5.5 | Sliding-window feature aggregation |
| Messaging | Apache Kafka + ZooKeeper (Confluent images) | 7.5.0 | Metric transport and monitored workload |
| Database | MongoDB | 8 | Time-series raw metrics, features, detections, incidents, ground truth |
| Machine learning | scikit-learn `IsolationForest`, NumPy | 1.9.1, 2.4.6 | Unsupervised anomaly scores |
| Services | Python, kafka-python, pymongo, requests | 3.11 (containers) | Collector, writer, detector, Kafka workload |
| Dashboard | Streamlit, Plotly, pandas | 1.68.0, 7.2.0, 3.1.2 | LIVE and REPLAY user interface |
| Orchestration | Docker Compose | Docker Desktop (WSL2) | Single-host deployment |
| Docker API access | HAProxy | 2.8 | Read-only allow-list in front of the Docker socket |

## Data Collection and Streaming Pipeline

**Collection.** `cg-collector` (`app/cg/collector.py`) scrapes, every 5 s, the Docker Engine API through the proxy, NameNode
and DataNode JMX, the YARN REST API, the Spark master and worker JSON endpoints, and Kafka end and committed offsets (the
collector never joins the consumer groups). It publishes about 400 metric series per cycle (about 80 events/s) to
`cg.metrics.raw` as `cg.metric.v1` JSON events. All events of one cycle carry the same timestamp, aligned on multiples of
5 s, so a complete 30 s window holds exactly 6 samples. A metric that could not be measured is absent, never 0. Every
scrape target also reports `endpoint_up` with a status (`ok`, `unavailable`, `timeout`, `http_error`, ...).

**Aggregation.** `cg-streaming` (`streaming/aggregate.py`) reads `cg.metrics.raw` with an explicit schema and event time
`ts_ms`, applies a 15 s watermark and groups by 30 s windows sliding every 10 s and by `(source, entity, metric)`. It emits
`avg, min, max, std, first, last, change, count, completeness` to `cg.features` in append mode, with a checkpoint on a local
Docker volume (not HDFS, so that an HDFS incident cannot stall the monitoring pipeline). Invalid records, including
timestamps more than 60 s in the future or 1 h in the past, are counted as a metric instead of being dropped silently.

**Persistence.** `cg-writer` (`app/cg/writer.py`) upserts each feature on `_id = feature_id`
(`<window_start_ms>|<source>|<entity>|<metric>`) and inserts raw events into a MongoDB time-series collection
(48 h retention). Offsets are committed only after the write succeeds, so delivery is at-least-once and re-delivery is
harmless.

**Latency (measured).** A window reaches MongoDB about 31 s after it ends (window + watermark, append mode). A metric change
appears in the first window containing it after about 31–60 s. The fast path does not wait for windows: availability
incidents open 2–5 s after the failure.

| Topic | Partitions | Retention | Producer → consumers |
|---|---|---|---|
| `cg.metrics.raw` | 3 | 24 h | collector → streaming, writer, detector (fast path) |
| `cg.features` | 1 | 24 h | streaming → writer, detector (window path) |
| `cg.workload.events` | 3 | 6 h | kafka-producer → kafka-consumer (lag scenario target) |

## Machine Learning Approach

Instead of one model over the whole cluster, there is **one Isolation Forest per subsystem**, each on 4–5 window features
fixed after `train-01` and before calibration (`app/cg/mlfeatures.py`, frozen in
[`models/if-v1/manifest.json`](models/if-v1/manifest.json)):

| Model | Features (30 s window statistics) | Threshold |
|---|---|---|
| `compute` | `cpu_limit_pct` avg and min of both Spark workers | 0.5167 |
| `hdfs` | `nn_last_contact_s` max of both DataNodes (NameNode view), `under_replicated_blocks` max, NameNode `total_load` avg, NameNode container `cpu_pct` avg | 0.7223 |
| `kafka` | workload consumer group `lag` max and change, `consume_rate − produce_rate` avg, `produce_rate` avg | 0.6204 |

- **Model.** `IsolationForest(n_estimators=200, max_samples="auto", contamination="auto", max_features=1.0, bootstrap=False, random_state=42)`.
  No feature scaling is applied, because the forest is invariant to per-feature linear scaling. Training means and
  standard deviations are stored only to explain alerts with z-scores.
- **Score.** `−score_samples(x)` in (0, 1], higher is more anomalous. It is an anomaly score, **not a probability**.
- **Excluded features.** Identifiers, timestamps, labels and binary availability states (`up`, `endpoint_up`,
  `live_datanodes`, `alive_workers`). These states are constant in normal traffic, so a tree cannot learn from them. The
  rules handle them instead.
- **Missing values.** A missing feature is replaced by its training median and reported. A subsystem with more than 50 % of
  its features missing is reported as not scored.
- **Thresholds.** Chosen on `calib-03` only. For each subsystem, the threshold is the second-highest calibration score, which
  gives a window-level false-positive rate ≤ 1 % on 118 normal windows (1 allowed exceedance).
- **ML alert.** Score above the threshold in **2 consecutive windows** of the same subsystem.

## Hybrid Anomaly Detection

`cg-detector` (`app/cg/detector.py`) runs two consumers that share one incident state (`app/cg/detection.py`). The same
`DetectorCore` code is replayed offline by `scripts/evaluate.py`, so live behaviour and evaluation use identical logic.

```mermaid
flowchart LR
    RAW{{"cg.metrics.raw"}} --> FAST["Fast availability rules<br/>R3-fast, R1-fast, R5-fast, EP"]
    FEAT{{"cg.features"}} --> RULES["Window rules R1 to R7"]
    FEAT --> IF["Isolation Forest x3<br/>compute, hdfs, kafka"]
    IF --> STREAK["ML alert<br/>2 consecutive windows above threshold"]
    FAST --> INC["Incident per subsystem<br/>method: rule, ml or both"]
    RULES --> INC
    STREAK --> INC
    INC --> MDB[("MongoDB<br/>detections, incidents")]
```

**Window rules** (`app/cg/rules.py`, `rules-v1.1`):

| Rule | Condition on a 30 s window | Severity | Type |
|---|---|---|---|
| R1 | `live_datanodes.min < 2` or `dead_datanodes.max > 0` | critical | `datanode_down` |
| R2 | `under_replicated_blocks.max > 5` in 2 consecutive windows | warning | `replication` |
| R3 | `up.min == 0` for a monitored container | critical | `container_down` |
| R4 | Spark worker `cpu_limit_pct.avg > 85` in 2 consecutive windows | warning | `cpu_overload` |
| R5 | `alive_workers.min < 2` | critical | `spark_worker_lost` |
| R6 | workload consumer `lag.max > 1000`, or lag rising in 3 consecutive windows with `lag.max > 100` | warning | `kafka_lag` |
| R7 | YARN `lost_nodes.max > 0` or `unhealthy_nodes.max > 0` | warning | `yarn_node` |

**Fast availability rules** run on each raw event, without waiting for a window: container `up == 0` (R3-fast),
`live_datanodes < 2` (R1-fast), `alive_workers < 2` (R5-fast), and a monitoring endpoint `unavailable` or `timeout` for
2 consecutive cycles (EP).

**Incident lifecycle.** There is at most one open incident per subsystem (`compute`, `hdfs`, `kafka`, `yarn`, `monitoring`,
`platform`). It records every signal: rules, fast rules, ML score, targets and observed values.

```mermaid
stateDiagram-v2
    [*] --> Open: first signal (rule, fast rule or ML alert)
    Open --> Open: new signal adds rules, targets, ML score
    Open --> Resolved: 2 consecutive windows without signal and no active fast condition
    Resolved --> [*]
```

A fast condition whose entity stops reporting expires after 60 s. Open incidents are reloaded from MongoDB when the detector
starts (`restore_open`), so a restart updates the existing incident instead of creating a duplicate.

## Controlled Fault Injection

All injections go through `scripts/inject.py`. It accepts only allow-listed targets, caps every injection at 300 s,
refuses to start while another injection is active, always restores in a `finally` block (also on Ctrl-C), and records
`t_inject`, `t_restore`, `t_recovered` and direct probe readings in the MongoDB collection `injections`.

| ID | Scenario | Target | Injection | Restoration |
|---|---|---|---|---|
| S1 | DataNode shutdown | `cg-datanode2` | `docker stop` | `docker start`, wait for 2 live DataNodes |
| S2 | Spark worker CPU overload | `cg-spark-worker-1` (2-CPU limit) | 4 `yes` processes under `timeout` | automatic; `pkill -x yes` as a safety net |
| S3 | Kafka consumer lag | `cg-kafka-consumer` | expiring control file: `slow` (200 ms per message) or `pause` | automatic at expiry; wait for lag < 100 |

## Experimental Methodology

The protocol ([docs/EXPERIMENTAL_PROTOCOL.md](docs/EXPERIMENTAL_PROTOCOL.md)) was written before the experiments. Its
deviations are listed in §7 of that document.

```mermaid
flowchart LR
    T["train-01<br/>45 min normal traffic<br/>264 clean windows"] --> FIT["Fit 3 Isolation Forests"]
    FIT --> C["calib-03<br/>20 min normal traffic<br/>118 windows"]
    C --> TH["Thresholds: FPR at most 1 %<br/>rules adjusted to v1.1"]
    TH --> FZ["Freeze model, thresholds, rules<br/>2026-12-07 23:25 UTC"]
    FZ --> TE["test-01<br/>265 windows, 6 injections<br/>evaluated once"]
    TE --> EV["scripts/evaluate.py<br/>results/eval/test-01/"]
```

- **Separate runs, no leakage.** Training, calibration and test are different recording sessions. No window is shared, the
  model sees only normal traffic, and thresholds come only from `calib-03`. `test-01` started at 23:26:10 UTC, after the
  freeze. The model artifact hash (`fdf55732f849…`) is stored with the test record.
- **Normal traffic** is recorded by `scripts/record_normal.py` with pre-flight checks, a seeded intensity schedule (0.6–1.6×
  the base workload in 5-minute blocks) and guard checks every 30 s. `train-01` recorded 267 windows; 3 windows around a
  collector gap were excluded, leaving **264**.
- **Invalid runs are kept, not hidden.** `calib-01` and `calib-02` were invalidated by laptop standby and never used
  ([results/runs/experiments_index.json](results/runs/experiments_index.json)).
- **Test run.** `scripts/run_test.py --run-id test-01 --seed 2027`: 6 minutes of normal traffic, then 2 injections of each
  scenario in a seeded shuffled order, each followed by 4 minutes of normal traffic.
- **Labels.** A window is `anomalous` if it overlaps `[t_inject, t_restore]`, and `transition` if it overlaps the recovery
  period `(t_restore, max(t_restore + 60 s, t_recovered)]`. Transition windows are excluded from window metrics.
- **Dataset.** 265 windows: **127 normal**, **102 anomalous** (CPU 39, DataNode 30, Kafka lag 33), **36 transition**
  (excluded), so 229 windows are evaluated. There are **6 incident episodes**.

## Experimental Results

All numbers below are copied from [`results/eval/test-01/metrics.json`](results/eval/test-01/metrics.json), produced by
`scripts/evaluate.py`. Nothing was recomputed for this README.

### Window level (229 evaluated windows)

| Method | Precision | Recall | F1-score | FPR | TP | FP | FN | TN |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Rule-based (window rules R1–R7) | 100% | 81.4% | 89.7% | 0% | 83 | 0 | 19 | 127 |
| Isolation Forest (score > threshold) | 87.1% | 79.4% | 83.1% | 9.4% | 81 | 12 | 21 | 115 |
| **Hybrid (rules OR Isolation Forest)** | **89.2%** | **97.1%** | **93.0%** | 9.4% | 99 | 12 | 3 | 115 |
| Isolation Forest alert (2 consecutive windows) | 92.4% | 71.6% | 80.7% | 4.7% | 73 | 6 | 29 | 121 |

Window recall per incident type:

| Method | CPU overload | DataNode down | Kafka lag |
|---|---:|---:|---:|
| Rules | 69.2% | 96.7% | 81.8% |
| Isolation Forest | 97.4% | 36.7% | 97.0% |
| Hybrid | 97.4% | 96.7% | 97.0% |

Isolation Forest per subsystem, each scored against its own incident type: compute precision 77.6%, recall 97.4%,
FPR 8.7% (11 of 127 normal windows); hdfs precision 100%, recall 36.7%, FPR 0%; kafka precision 97.0%, recall 97.0%,
FPR 0.8%.

### Episode level (6 episodes, delay after injection)

| Episode | Fast rules | Window rules | Isolation Forest | Hybrid | Resolved after restore |
|---|---:|---:|---:|---:|---:|
| Kafka lag, slow, 121 s | – | +71 s | +51 s | +51 s | 80 s |
| CPU, 180 s | – | +72 s | (+3 s)\* | (+3 s)\* | 82 s |
| DataNode, 121 s | +4 s | +40 s | +50 s | +4 s | 79 s |
| Kafka lag, pause, 151 s | – | +69 s | +59 s | +59 s | 78 s |
| CPU, 151 s | – | +77 s | +57 s | +57 s | 76 s |
| DataNode, 121 s | +2 s | +43 s | +53 s | +2 s | 83 s |

\* In CPU episode 1, the compute score was already above the threshold about 70 s **before** the injection (a false alarm
that continued into the incident). It is not a genuine 3 s detection. Under a stricter post-onset definition
([`episodes_onset.json`](results/eval/test-01/episodes_onset.json)), Isolation Forest detects 5 of 6 episodes and the hybrid
delay for that episode is 72 s (rule R4). The rules detect 6 of 6 under both definitions.

### Reading the results

- **Rules win on availability failures.** The fast rules flag a stopped DataNode in 2–4 s. Isolation Forest needs about 50 s,
  because its HDFS feature (`nn_last_contact_s`) leaves its normal range only after about 30 s.
- **Isolation Forest reacts earlier to gradual degradations.** On CPU overload and Kafka lag it alerted after 51–59 s,
  against 69–77 s for R4 and R6, with higher window recall (97% against 69% and 82%). R4 needs two windows averaging above
  85%, and R6 waits for a lag above 1,000 messages. Lower rule thresholds might close part of this gap; that was not tested.
- **The combination gives the best recall and F1** (97.1% and 93.0%), at the false-positive rate of Isolation Forest (9.4%).
  The cost is concentrated on the compute model. The normal Spark workload produces CPU bursts close to its threshold, and
  20 minutes of calibration data underestimated that variability (compute FPR 0.8% on calibration, 8.7% on test).
- **False-alarm incidents in normal time:** rules 0, Isolation Forest 1 over 21 minutes (2.8 per hour). That rate rests on a
  single event.
- **Scope.** One host, one evening of data, 6 episodes, overlapping windows. These are observations on this testbed, not a
  validation for production clusters.

![Confusion matrices on test-01](results/eval/test-01/confusion_matrices.png)

![Isolation Forest scores and ground truth on test-01](results/eval/test-01/scores_timeline.png)

## Dashboard Screenshots

All screenshots are unedited captures of the project dashboard. LIVE images come from the running cluster; REPLAY images
come from the recorded `test-01` experiment and carry the REPLAY banner.

| AI detection: scores, thresholds and alerts (REPLAY) | Incident Center: hybrid incident, resolved (REPLAY) |
|---|---|
| ![AI detection](docs/images/ai-detection-replay.png) | ![Hybrid incident detail](docs/images/incident-hybrid-resolved-replay.png) |
| **Experimental evaluation (REPLAY)** | **Infrastructure: HDFS and YARN (REPLAY)** |
| ![Experimental evaluation](docs/images/experimental-evaluation-replay.png) | ![HDFS](docs/images/infrastructure-hdfs-replay.png) |
| **Infrastructure: Spark (REPLAY)** | **Infrastructure: Kafka and pipeline lag (REPLAY)** |
| ![Spark](docs/images/infrastructure-spark-replay.png) | ![Kafka](docs/images/infrastructure-kafka-replay.png) |

The incident shown in the Incident Center was opened by the fast rules, joined by Isolation Forest (method "Hybrid"), and
resolved automatically after the DataNode came back.

## Getting Started

> Tested on **Windows 11 with Docker Desktop (WSL2 backend)**. The helper scripts are PowerShell. Linux and macOS were not
> tested. The Compose file and the Python code are not Windows-specific, but the `.ps1` scripts are.

### Prerequisites

| Requirement | Tested with | Notes |
|---|---|---|
| Docker Desktop with Compose v2 | Docker Desktop 29.6 (Phase 1 record), WSL2 VM with 8 GB | The full stack used about 5.9–6.1 GiB in containers. Allow at least 8 GB for the Docker VM. |
| Host | Intel i7-13650HX, 15.7 GB RAM | Plug the laptop in: standby suspends WSL and breaks timing. |
| Python on the host | 3.13.9 | For scripts, tests and REPLAY on the host. Containers use Python 3.11. |
| Git, PowerShell 5.1+ | | |

### 1. Clone and configure

```powershell
git clone https://github.com/An4ss3/ClusterGuard-AI.git
cd ClusterGuard-AI
Copy-Item .env.example .env        # then replace the three change-me-* passwords (see the comments in the file)
```

### 2. Host Python environment

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
.\.venv\Scripts\python -m pytest -q tests                      # 60 tests, no Docker needed
```

### 3. Model artifact

The detector loads `models/if-v1/models.joblib` (about 6 MB). The binary is not stored in Git. Its manifest, thresholds and
SHA-256 are: [`models/if-v1/manifest.json`](models/if-v1/manifest.json).

1. Download `models.joblib` from the GitHub Release **`v1.0.0`** of this repository.
2. Check the hash before loading it. A joblib file is a pickle and can execute code when it is loaded.

   ```powershell
   (Get-FileHash models\if-v1\models.joblib -Algorithm SHA256).Hash.ToLower()
   # must equal artifact.sha256 in models/if-v1/manifest.json: fdf55732f849dbe89eeb813d61c7c79fd4fc1314a0016e1e2391f8549186c954
   ```

Without this file, `cg-detector` exits at start-up and Docker restarts it in a loop, so the preflight reports it as not
running. Collection, streaming, storage and the dashboard keep working, and REPLAY needs no model at all.

### 4. Start the stack

```powershell
docker compose up -d                 # builds clusterguard/app:1 and clusterguard/dashboard:1 on first run
docker compose ps                    # 21 containers running; cg-kafka-init "Exited (0)" is expected
powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1          # infrastructure smoke test
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step preflight  # containers + pipeline checks
```

All healthchecks passed about 2 minutes after start-up on the test machine. Then open the dashboard at
<http://127.0.0.1:8501>.

## Configuration

All settings are in `.env`, created from [`.env.example`](.env.example). It is git-ignored.

| Variable | Default | Purpose |
|---|---|---|
| `CG_MONGO_ROOT_USER`, `CG_MONGO_ROOT_PASSWORD` | `cg_root`, placeholder | MongoDB administrator, administration only |
| `CG_MONGO_APP_USER`, `CG_MONGO_APP_PASSWORD` | `cg_app`, placeholder | `readWrite` user for writer and detector |
| `CG_MONGO_DASH_USER`, `CG_MONGO_DASH_PASSWORD` | `cg_dash`, placeholder | `read`-only user for the dashboard |
| `CG_MONGO_DB` | `clusterguard` | Database name |
| `CG_PORT_HDFS_UI`, `CG_PORT_YARN_UI`, `CG_PORT_SPARK_UI`, `CG_PORT_KAFKA`, `CG_PORT_MONGO`, `CG_PORT_DASHBOARD` | 9870, 8088, 8090, 9094, 27018, 8501 | Host ports, bound to 127.0.0.1 |
| `CG_PERIOD_S` | 5 | Collection period in seconds |
| `CG_YARN_ENABLED` | true | Skip YARN scraping when false |
| `CG_KW_RATE` | 20 | Kafka workload production rate (messages/s) |
| `CG_STREAMING_MASTER` | `spark://spark-master:7077` | `local[2]` runs the streaming job outside the monitored Spark cluster |
| `CG_HDFS_WORKLOAD_INTERVAL_S`, `CG_HDFS_WORKLOAD_MR_EVERY`, `CG_SPARK_WORKLOAD_INTERVAL_S` | 60, 10, 60 | Workload pacing |

MongoDB users are created from `.env` only on the first start of an empty `mongo_data` volume. To change the dashboard
password later, edit `.env` and run `scripts\create_dash_user.ps1`.

## Running the Infrastructure

| UI / endpoint | Address |
|---|---|
| ClusterGuard dashboard | <http://127.0.0.1:8501> |
| HDFS NameNode | <http://127.0.0.1:9870> |
| YARN ResourceManager | <http://127.0.0.1:8088> |
| Spark master | <http://127.0.0.1:8090> |
| Kafka (host clients) | `127.0.0.1:9094` (in containers: `kafka:29092`) |
| MongoDB (host clients) | `127.0.0.1:27018`, database `clusterguard` |

```powershell
docker compose stop                                              # stop and keep all data
docker compose up -d                                             # restart
docker compose stop resourcemanager nodemanager hdfs-workload    # lighter mode without YARN (about 0.6 GB less)
docker compose down                                              # remove containers, keep volumes
```

`docker compose down -v` deletes every ClusterGuard volume (HDFS, Kafka, MongoDB, Spark checkpoint). Use it only for a full
reset.

Stop the stack with `docker compose stop` before shutting down or suspending the host. A hard stop of Docker or WSL during a
Spark micro-batch can leave empty files in the streaming checkpoint, and the streaming job then fails to restart with
`Incomplete log file`.

Useful checks with the stack running:

```powershell
.\.venv\Scripts\python scripts\phase1_checks.py pipeline         # raw metrics, features, MongoDB freshness, duplicates, gaps
.\.venv\Scripts\python scripts\evidence.py mongo-summary         # collection counts, latest window, duplicates
.\.venv\Scripts\python scripts\evidence.py latency --minutes 10  # window end -> MongoDB delays
```

## Running Fault Injection Scenarios

With the stack running and the dashboard open:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step datanode -Duration 90   # S1 DataNode shutdown
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step cpu      -Duration 90   # S2 Spark worker CPU overload
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step kafka    -Duration 90   # S3 Kafka consumer lag
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step verify                  # HDFS, Spark, stressors, open incidents
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step cleanup                 # restore-all + remove control files
```

The same scenarios can be run directly:

```powershell
.\.venv\Scripts\python scripts\inject.py datanode  --duration 150
.\.venv\Scripts\python scripts\inject.py cpu       --duration 150 --workers 4
.\.venv\Scripts\python scripts\inject.py kafka-lag --duration 150 --mode slow --delay-ms 200
.\.venv\Scripts\python scripts\inject.py restore-all
```

Expected behaviour (from the recorded runs): a DataNode incident opens within about 5 s. CPU and Kafka lag incidents open
after about 50–80 s, because they depend on window statistics. Every incident resolves by itself about 75–100 s after
restoration (two clear windows plus pipeline latency). The demonstration script is in
[docs/DEMO_GUIDE.md](docs/DEMO_GUIDE.md).

## LIVE and REPLAY Modes

| | LIVE | REPLAY |
|---|---|---|
| Data | Current telemetry in MongoDB (read-only user) | Recorded `test-01` experiment in `results/` (versioned) |
| Requires | The running stack | Nothing but Python (no Docker, no MongoDB) |
| Open | <http://127.0.0.1:8501> | `http://127.0.0.1:8501/?mode=replay` or `scripts\demo.ps1 -Step replay` |
| Banner | green LIVE banner with the age of the last measurement | orange "REPLAY — historical recording" banner and replay clock |

`scripts\demo.ps1 -Step replay` starts the dashboard on the host (port 8502) from `.venv`. In REPLAY you can jump to an
injection and play the recording back.

Dashboard sections: Overview, Infrastructure (HDFS & YARN, Spark, Kafka, Containers), AI Detection, Incident Center,
Experimental Evaluation.

## Reproducing the Experiments

The frozen outputs are versioned in `results/`. The raw experiment exports (`data/experiments/`, about 19 MB for `train-01`,
`calib-03` and `test-01`) are not in Git. Their SHA-256 values are in
[`results/runs/SHA256SUMS.txt`](results/runs/SHA256SUMS.txt).

```powershell
.\.venv\Scripts\python scripts\record_normal.py --run-id train-02 --split train --minutes 45   # new normal-traffic run
.\.venv\Scripts\python scripts\run_test.py --run-id test-02 --seed 2027                     # new labelled test run (model must be frozen)
.\.venv\Scripts\python scripts\evaluate.py --run-id test-02                                 # metrics, plots, windows.csv in results/eval/
```

`evaluate.py` reads the exports from `data/experiments/<run>/` and the ground truth from the MongoDB `injections` collection.

> **Warning.** `scripts/train_model.py dataset` and `train` overwrite `results/dataset_*` and `models/if-v1/` without asking.
> Only `calibrate` refuses to change a frozen model. Run them only in a separate clone if you want to keep the published
> `if-v1` results intact.

## Project Structure

```
ClusterGuard-AI/
├── docker-compose.yml        # 21 permanent services, networks, volumes
├── .env.example              # configuration template (copy to .env)
├── requirements-dev.txt      # host packages for scripts, tests and REPLAY
├── app/                      # image clusterguard/app:1 (Python 3.11)
│   └── cg/                   # collector, writer, detector, detection core, rules, ML features/model, Kafka workload
├── streaming/aggregate.py    # Spark Structured Streaming job (raw metrics -> window features)
├── dashboard/                # Streamlit dashboard (LIVE / REPLAY), image clusterguard/dashboard:1
├── infra/                    # Hadoop XML, Kafka topics, MongoDB init, Docker API proxy, smoke job
├── workloads/                # HDFS/MapReduce and Spark workloads
├── models/if-v1/             # frozen manifest (features, thresholds, hashes); models.joblib from the release
├── results/                  # frozen evaluation outputs, dataset manifest, run summaries, replay export
├── scripts/                  # injector, recorder, training, evaluation, demo, smoke tests, audits
├── tests/                    # pytest unit tests + Spark batch check
├── docs/                     # architecture, protocol, verification records, guides, images
└── presentation/             # final slide deck (PPTX, PDF) and its assets
```

Documentation:

| Document | Content |
|---|---|
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | Design decisions, metric sources, schemas, MongoDB model, resource budget |
| [EXPERIMENTAL_PROTOCOL.md](docs/EXPERIMENTAL_PROTOCOL.md) | Splits, scenarios, labelling, metrics, deviations |
| [PHASE1_VERIFICATION.md](docs/PHASE1_VERIFICATION.md) | Pipeline verification record (latency, watermark, restarts, resources) |
| [PHASE2_ML_VERIFICATION.md](docs/PHASE2_ML_VERIFICATION.md) | Dataset, model, calibration, test-01 evaluation, live detector |
| [PHASE4_UI_VERIFICATION.md](docs/PHASE4_UI_VERIFICATION.md) | Dashboard verification record |
| [DEMO_GUIDE.md](docs/DEMO_GUIDE.md) | Step-by-step live demonstration |
| [REQUIREMENTS.md](docs/REQUIREMENTS.md), [ROADMAP.md](docs/ROADMAP.md) | Original requirements and plan |
| [PUBLICATION_CHECKLIST.md](docs/PUBLICATION_CHECKLIST.md) | Secret and privacy audit procedure |

## Testing

```powershell
.\.venv\Scripts\python -m pytest -q tests                       # 60 unit tests: parsers, schema, rules, ML features,
                                                                 # incident lifecycle, writer, dashboard (no Docker)
powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1             # unit tests + Spark batch check + live pipeline (~3 min)
powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1 -Incidents  # + the 3 scenarios (~15 min)
```

The GitHub Actions workflow [`.github/workflows/tests.yml`](.github/workflows/tests.yml) runs the unit tests on every push
and pull request. The Spark batch check (`tests/spark/spark_aggregate_check.py`, run in `apache/spark:3.5.5` by
`smoke_phase1.ps1`) and the end-to-end checks need Docker and run locally only.

## Limitations

- **Single host, synthetic workloads.** Everything runs on one laptop. Normal traffic comes from seeded synthetic workloads,
  and the incidents are controlled injections of three types.
- **Small evaluation.** One test run with 6 episodes (2 per scenario) and 21 minutes of normal time. Windows overlap by 20 s,
  so the 229 evaluated windows are not independent samples, and the window metrics overstate the effective sample size.
- **Compute false positives.** The compute model has an 8.7% window FPR on test, against 0.8% on calibration. Twenty minutes of
  calibration data did not capture the CPU variability of the normal workload.
- **Calibrated rules.** R2 and R6 were adjusted on `calib-03` because the original thresholds fired on normal traffic. The rule
  baseline is therefore "calibrated rules", not the untouched first version.
- **Not run:** the 3-seed robustness check planned in the protocol, and a test of lower rule thresholds for R4 and R6.
- **Resolution depends on the window path.** Incidents resolve only when new feature windows arrive. If the streaming job is
  down, existing incidents stay open until it recovers.
- **Shared components.** The pipeline uses the monitored Kafka broker and Spark workers. A Kafka outage therefore also stops
  the pipeline, and the dashboard shows stale, then missing telemetry (status Unknown) instead of an incident while it lasts.
- **Near real time.** Window-based detections arrive 30–90 s after a change, by design (30 s window plus 15 s watermark).

## Future Improvements

- Longer and repeated calibration runs to reduce compute false positives. Per-subsystem alert policies (for example, 2
  consecutive windows for compute only).
- More scenarios (NameNode failure, disk pressure, network latency) and several independent test runs, with confidence
  intervals and the planned multi-seed check.
- Dedicated Kafka and Spark resources for the monitoring pipeline, and an alert when the window path is stale.
- Multi-host deployment and an outbound notification channel for incidents.

## License

Original code and documentation are released under the [MIT License](LICENSE). Third-party components (Hadoop, Spark, Kafka,
MongoDB, HAProxy and the Python packages) are pulled at run time and keep their own licenses; see [NOTICE](NOTICE).
The Hadoop configuration in `infra/hadoop/` follows the configuration validated in the ENSA Fès Big Data Analytics labs.

## Author

**Anasse HARKI** ([@An4ss3](https://github.com/An4ss3)). 3IACN programme, ENSA Fès, Big Data Analytics (M356).
