# ClusterGuard AI — Roadmap

Today: Sunday 2026-12-06, 22:00. Freeze: Wednesday 2026-12-09, 18:00. Defense: Thursday 2026-12-10, morning.

Each phase ends when its acceptance criteria pass with real commands. If a phase overruns, cut from the "cut first" column, never from the live demo path.

| Phase | When | Deliverables | Acceptance criteria | Cut first if late |
|-------|------|--------------|---------------------|-------------------|
| 0. Bootstrap | Sun 6, evening | Docs, `docker-compose.yml`, Hadoop config, workloads, smoke tests, git repo | All containers healthy; HDFS file with replication 2 on 2 live DataNodes; 2 Spark workers ALIVE; Spark job writes Parquet to HDFS; Kafka produce/consume OK; Spark↔Kafka connector OK; MongoDB `cg_app` read/write OK; idle RAM measured | – |
| 1. Ingestion + streaming | Mon 7 | `collector/`, Kafka producer/consumer workload, `streaming/aggregate.py`, `features → MongoDB` writer | `cg.metrics.raw` receives ≥ 40 metrics every 5 s; `cg.features` emits one batch per 10 s slide; window docs visible in MongoDB; stop/start of a DataNode visible in raw metrics within 10 s | YARN metrics, block-IO metrics |
| 2. Detection + experiments | Mon 7 evening → Tue 8 | `detector/` (rules + IF + incidents), `scripts/inject.py`, runs `train-01` (Mon night), `calib-01`, `test-01`, `scripts/evaluate.py`, `results/` | Each scenario restored automatically; incidents in MongoDB for all 3 scenarios in calib; evaluation table produced from test data only | Extra seeds, `test-02` |
| 3. Dashboard | Tue 8 afternoon → Wed 9 morning | `dashboard/app.py` (Streamlit) | Shows health, live metrics, scores vs threshold, rule alerts, incidents; refresh ≤ 10 s; usable during a live injection | Historical drill-down pages |
| 4. Delivery | Wed 9 | README, report, slides, backup demo video, rehearsal | Clean clone → `docker compose up -d` → demo works; full rehearsal of the 3 scenarios in < 15 min | Polish |

## Demo script (target: 10 minutes)

1. `docker compose ps`: cluster healthy. Open the dashboard.
2. S1: stop `cg-datanode2` → R1/R3 alerts, IF score, incident created → restart → recovery.
3. S2: CPU overload on `cg-spark-worker-1` → CPU and IF score rise → automatic end.
4. S3: pause the consumer → lag grows → unpause → lag drains.
5. Show the evaluation table from `test-01` and its limits.

## Risks

| Risk | Mitigation |
|------|------------|
| Host RAM is short (≈ 1.6 GB free on Windows at audit time) | Close Opera/Eclipse during runs; lighter mode without YARN; record a backup video |
| Streaming latency too high for live demo | Window 30 s / slide 10 s; demo injections of 180 s |
| Not enough time for long runs | `train-01` recorded overnight Monday |
| Spark `--packages` download fails during demo | Ivy cache volume populated in Phase 0 |

## Progress (updated 2026-12-08 01:15 UTC)

| Phase | Status | Record |
|-------|--------|--------|
| 0 Bootstrap | done 2026-12-06 | README, smoke_test.ps1 |
| 1 Ingestion + streaming | done 2026-12-07 | docs/PHASE1_VERIFICATION.md |
| 2 Detection + experiments | done 2026-12-08 00:30 (train-01, calib-03, test-01) | docs/PHASE2_ML_VERIFICATION.md |
| 3 Dashboard (merged with demo integration as Phase 4) | done 2026-12-08 01:15 | docs/PHASE4_UI_VERIFICATION.md, docs/DEMO_GUIDE.md |
| 4 Delivery: report, slides, backup video, rehearsal | next (Tue 8 – Wed 9) | – |
