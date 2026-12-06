# ClusterGuard AI — Intelligent Big Data Cluster Monitoring

AIOps platform for a local Hadoop/Spark/Kafka cluster: metrics collector → Kafka → Spark Structured Streaming → rules + Isolation Forest → MongoDB → Streamlit.
ENSA Fès, 3IACN, Big Data Analytics.

Status: **Phase 0 done** (infrastructure + workloads). See `docs/ROADMAP.md`.

## Stack

Hadoop 3.4.3 (HDFS: 1 NameNode, 2 DataNodes, replication 2; YARN: 1 RM, 1 NM), Spark 3.5.5 standalone (1 master, 2 workers), Confluent Kafka 7.5.0 + ZooKeeper, MongoDB 8. Everything in Docker Compose project `clusterguard` (containers `cg-*`, network `clusterguard_net`).

## Quick start (Windows PowerShell)

```powershell
Copy-Item .env.example .env      # then set the two passwords in .env
docker compose up -d             # ~2 min until all healthchecks pass
docker compose ps
powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1
```

Requirements: Docker Desktop with ≥ 6 GB for the WSL2 VM (the stack uses ≈ 4.8 GB with workloads running).

| UI / endpoint | Address |
|---------------|---------|
| HDFS NameNode | http://127.0.0.1:9870 |
| YARN ResourceManager | http://127.0.0.1:8088 |
| Spark master | http://127.0.0.1:8090 |
| Kafka (host clients) | 127.0.0.1:9094 (in containers: `kafka:29092`) |
| MongoDB (host clients) | `mongodb://cg_app:<pwd>@127.0.0.1:27018/clusterguard?authSource=clusterguard` |

## Workloads

- `cg-hdfs-workload`: writes, reads and deletes a 16 MB file every 60 s; MapReduce `pi` on YARN every 10 iterations.
- `cg-spark-workload`: long-running PySpark application that aggregates 300k synthetic rows and writes Parquet to HDFS every 60 s.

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
scripts/smoke_test.ps1   Phase 0 validation
docs/                    requirements, architecture, roadmap, experimental protocol
```
