# ClusterGuard AI — Intelligent Big Data Cluster Monitoring

AIOps platform for a local Hadoop/Spark/Kafka cluster: metrics collector → Kafka → Spark Structured Streaming → rules + Isolation Forest → MongoDB → Streamlit.
ENSA Fès, 3IACN, Big Data Analytics.

Status: **Phase 4 done**: live dashboard (LIVE + REPLAY), demo script, independent evaluation `test-01`, live detector. See `docs/DEMO_GUIDE.md`, `docs/PHASE4_UI_VERIFICATION.md`, `docs/PHASE2_ML_VERIFICATION.md`, `docs/PHASE1_VERIFICATION.md`. Before any publication: `docs/PUBLICATION_CHECKLIST.md`. License: MIT (see `LICENSE`, `NOTICE`).

## Stack

Hadoop 3.4.3 (HDFS: 1 NameNode, 2 DataNodes, replication 2; YARN: 1 RM, 1 NM), Spark 3.5.5 standalone (1 master, 2 workers), Confluent Kafka 7.5.0 + ZooKeeper, MongoDB 8. Everything in Docker Compose project `clusterguard` (containers `cg-*`, network `clusterguard_net`).

## Quick start (Windows PowerShell)

```powershell
Copy-Item .env.example .env      # then set the two passwords in .env
docker compose up -d             # ~2 min until all healthchecks pass
docker compose ps
powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1
```

Requirements: Docker Desktop with ≥ 7 GB for the WSL2 VM (the full pipeline uses ≈ 5.9 GB), Python 3.12+ on the host for the scripts:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python -m pip install kafka-python==3.0.13 pymongo==4.20.2 requests==2.34.2 pytest==9.2.0 scikit-learn==1.9.1 numpy==2.4.6 joblib==1.6.0 matplotlib==3.11.2
powershell -ExecutionPolicy Bypass -File scripts\smoke_phase1.ps1            # Phase 1 checks (~3 min)
```

| UI / endpoint | Address |
|---------------|---------|
| HDFS NameNode | http://127.0.0.1:9870 |
| YARN ResourceManager | http://127.0.0.1:8088 |
| Spark master | http://127.0.0.1:8090 |
| Kafka (host clients) | 127.0.0.1:9094 (in containers: `kafka:29092`) |
| ClusterGuard dashboard | http://127.0.0.1:8501 (`?mode=replay` for the historical test-01 replay) |
| MongoDB (host clients) | `mongodb://cg_app:<pwd>@127.0.0.1:27018/clusterguard?authSource=clusterguard` |

## Workloads

- `cg-hdfs-workload`: writes, reads and deletes a 16 MB file every 60 s; MapReduce `pi` on YARN every 10 iterations.
- `cg-spark-workload`: long-running PySpark application that aggregates 300k synthetic rows and writes Parquet to HDFS every 60 s.

## Monitoring pipeline (Phase 1)

- `cg-collector` scrapes Docker (through `cg-docker-proxy`, GET-only allow-list), NameNode/DataNode JMX, YARN, Spark master/workers and Kafka consumer lag every 5 s and publishes to `cg.metrics.raw`.
- `cg-streaming` (Spark Structured Streaming) aggregates 30 s windows sliding every 10 s, with a 15 s watermark, into `cg.features`. A feature reaches MongoDB about 31 s after its window ends.
- `cg-writer` upserts features into MongoDB `features` (`_id = feature_id`) and raw measurements into the time-series collection `metrics`; it commits Kafka offsets only after the write succeeds.
- `cg-kafka-producer` / `cg-kafka-consumer`: dedicated workload on `cg.workload.events` for the lag scenario.
- `cg-detector` (Phase 2): rules R1–R7, fast availability rules and three Isolation Forest models; writes `detections` and `incidents`. Needs `models/if-v1/` (rebuild: `python scripts/train_model.py dataset; train; calibrate --run calib-03`).

```powershell
.\.venv\Scripts\python scripts\inject.py datanode  --duration 150   # S1, also: cpu, kafka-lag, restore-all
.\.venv\Scripts\python scripts\evidence.py timeline namenode live_datanodes --minutes 10
.\.venv\Scripts\python scripts\record_normal.py --run-id train-02 --split train --minutes 45
```

## Dashboard and demo (Phase 4)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\create_dash_user.ps1   # once, on an existing MongoDB volume (read-only user cg_dash)
docker compose up -d dashboard                                           # http://127.0.0.1:8501
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step preflight   # also: dashboard, datanode, cpu, kafka, verify, cleanup, replay
```

REPLAY without the cluster (no Docker, no MongoDB): `scripts\demo.ps1 -Step replay`, or `cd dashboard; ..\.venv\Scripts\streamlit run app.py`
with `CG_DASH_MODE=replay`. Host packages for the dashboard and tests: `pip install streamlit==1.68.0 plotly==7.2.0 pandas==3.1.2 playwright==1.65.3`.

## Operations

```powershell
docker compose stop                                    # stop, keep data
docker compose up -d                                   # restart
docker compose stop resourcemanager nodemanager hdfs-workload   # lighter mode (no YARN), saves ~0.6 GB
docker compose --profile tools up -d spark-client      # Spark client (smoke tests, streaming job)
docker compose down                                    # remove containers, keep volumes
```

`docker compose down -v` deletes all ClusterGuard data volumes; it only affects `clusterguard_*` volumes.

## Layout

```
docker-compose.yml       infrastructure
infra/hadoop/            Hadoop XML config (from the TP-Hadoop lab + fast dead-node detection)
infra/kafka/             topic creation
infra/mongo/             app user, collections, indexes
infra/smoke/             Spark <-> Kafka smoke job
workloads/               reproducible HDFS/YARN and Spark workloads
app/cg/                  collector, writer, Kafka workload (image clusterguard/app:1)
streaming/               Spark Structured Streaming job
infra/docker-proxy/      read-only Docker API allow-list
scripts/                 smoke tests, injector, recorder, evidence tools
dashboard/               Streamlit dashboard (LIVE / REPLAY), image clusterguard/dashboard:1
results/                 frozen evaluation artifacts, dataset manifest, replay export
tests/                   unit tests (pytest) and Spark batch check
docs/                    requirements, architecture, roadmap, experimental protocol
```
