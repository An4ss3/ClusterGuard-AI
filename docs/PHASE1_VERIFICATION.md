# ClusterGuard AI — Phase 1 Verification Record

Date: Monday 2026-12-07 (all times UTC). Host: Windows 11, i7-13650HX, 15.7 GB RAM; Docker Desktop 29.6.1, WSL2 VM 8 GB.
All numbers below come from commands run on this date. Credentials are redacted. Raw logs: `data/evidence/` and `data/experiments/` (not versioned).

## 1. What runs

```
collector (5 s) --cg.metrics.raw--> Spark Structured Streaming (30 s / 10 s / wm 15 s) --cg.features--> writer --> MongoDB
     ^ docker-proxy (GET-only allow-list)                                                       \--cg.metrics.raw--> MongoDB time-series
kafka-producer --cg.workload.events--> kafka-consumer (group cg-workload-consumer, scenario 3 target)
```

19 running containers: 13 from Phase 0 plus `cg-docker-proxy`, `cg-collector`, `cg-kafka-producer`, `cg-kafka-consumer`, `cg-writer`, `cg-streaming`. YARN is kept (lightweight mode not needed).

## 2. Tests

| Test | Command | Result |
|------|---------|--------|
| Unit tests (parsers, rates, lag, schema, feature ids, control file, writer docs) | `.venv\Scripts\python -m pytest -q tests` | 39 passed |
| Spark aggregation on a batch DataFrame (avg/min/max/std/first/last/change, sliding windows, null std for 1 sample, 5 invalid records counted) | `spark_aggregate_check.py` in `apache/spark:3.5.5`, `local[1]` | `SPARK_AGGREGATE_TESTS_PASSED features=11 valid=7 invalid=5` |
| Phase 1 smoke test | `scripts\smoke_phase1.ps1 -Restart` | all steps PASS (log `data/evidence/smoke_phase1.log`). The Spark step was first reported as failed although it printed PASSED. Cause: PowerShell 5.1 sets `$?` to false after redirecting native stderr. The script was fixed to check the PASSED marker; the step was re-run alone and passed. |
| Incident assertions on recorded injections | `scripts\phase1_checks.py incident datanode/cpu/kafka-lag` | all PASS (`data/evidence/incident_checks.log`) |
| Phase 0 smoke test (inside the Phase 1 smoke test) | `scripts\smoke_test.ps1 -SkipSparkKafka` | 14/14 PASS. The Spark↔Kafka batch job is skipped because all 4 Spark cores are used; the connector is exercised continuously by `cg-streaming` |

## 3. Docker API exposure

Requests sent from inside `cg-collector` to `http://docker-proxy:2375`:

| Request | Status |
|---------|--------|
| GET /containers/json, /containers/{id}/json, /containers/{id}/stats?stream=false&one-shot=true | 200 |
| GET /containers/{id}/stats (streaming), /logs, /archive, /attach/ws, /images/json, /volumes | 403 |
| POST /containers/{id}/stop, POST /containers/{id}/exec, DELETE /containers/{id} | 403 |

The proxy runs as uid 99 with supplementary group 0 (socket is `root:root 660`), read-only filesystem, all capabilities dropped, `no-new-privileges`, on an internal network with no host port. Only the proxy mounts the socket. Remaining exposure: container metadata, including environment variables, is readable through `/containers/{id}/json`.

## 4. Real samples

Raw event (`cg.metrics.raw`, 2026-12-07T13:55:40Z):

```json
{"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:40.000Z", "ts_ms": 1796651740000, "source": "docker", "entity": "cg-spark-worker-1", "metric": "cpu_pct", "value": 0.1773123559474897, "unit": "percent_core", "seq": 28}
{"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:40.000Z", "ts_ms": 1796651740000, "source": "kafka", "entity": "cg-workload-consumer/cg.workload.events", "metric": "lag", "value": 14.0, "unit": "messages", "seq": 28}
{"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:35.000Z", "ts_ms": 1796651735000, "source": "hdfs", "entity": "namenode", "metric": "endpoint_up", "value": 1.0, "unit": "bool", "status": "ok", "seq": 27}
```

Volume: 396 events per 5 s cycle (396 series: docker 20 entities, hdfs 4, kafka 4, spark 3, yarn 1, collector 1); collector cycle 109–118 ms; 0 dropped events.

Feature (`cg.features` / MongoDB `features`):

```json
{"feature_id": "1796651820000|docker|cg-spark-worker-1|cpu_pct", "window_id": "w30s10-20261207T135700Z",
 "window_start": "2026-12-07T13:57:00.000Z", "window_end": "2026-12-07T13:57:30.000Z", "unit": "percent_core",
 "avg": 23.65, "min": 0.38, "max": 51.13, "std": 25.34, "first": 0.50, "last": 44.85, "change": 44.36,
 "count": 6, "expected_count": 6, "completeness": 1.0, "processed_at": "2026-12-07T13:58:00.006Z"}
```

MongoDB query used: `db.features.find({entity: "namenode", metric: "live_datanodes", window_start: {$gte: ...}}).sort({window_start: 1})` (wrapped by `scripts/evidence.py timeline`).

## 5. Streaming window and watermark behaviour

Spark progress (batch 4–8 after start): each 10 s batch reads 776–792 raw rows and emits 388–398 feature rows (one window per slide). The watermark equals the previous batch's max event time − 15 s, e.g. batch 8: `max_event_time 13:57:35`, `watermark 13:57:10`.

Probe experiment (`scripts/watermark_probe.py`, 15:01:22Z and again 15:13:52Z):

| Probe | Expected | Observed |
|-------|----------|----------|
| on-time event | in 3 overlapping windows | 3 windows; first one in MongoDB 38.3 s / 40.3 s after sending, 30.9 s / 31.4 s after window end |
| event 120 s late | dropped by watermark | 0 features; Spark `numRowsDroppedByWatermark = 3` (one row per window it would have joined) |
| event 1 day in the future | invalid, must not move the watermark | 0 features; counted as `pipeline/cg-streaming/invalid_events` |

Latency over `train-01` (105,732 feature rows, steady state):

| Interval | p50 | p95 | max |
|----------|-----|-----|-----|
| window end → Spark `processed_at` | 30.0 s | 30.0 s | 30.0 s |
| window end → first MongoDB write | 31.3 s | 31.5 s | 33.6 s |
| last sample in window → MongoDB | 36.3 s | 36.5 s | 41.4 s |

So an event appears in MongoDB about 31–61 s after it is measured, depending on its position in the 30 s window. During restart and outage tests the maximum was 88.3 s. The pipeline is near-real-time; it is not instantaneous.

## 6. Controlled incidents

All three were injected with `scripts/inject.py`, which restores automatically and stores ground truth in `injections`. Probe columns come from direct reads (NameNode JMX, `docker stats`, Kafka offsets); pipeline columns come from MongoDB features.

| Scenario | Inject → restore | Direct probe | Pipeline (MongoDB features) | Recovery |
|----------|------------------|--------------|-----------------------------|----------|
| S1 DataNode `cg-datanode2` stopped | 14:55:41 → 14:58:12 (150 s) | stale after ≈21 s, dead after ≈61 s; under-replicated blocks 0 → 69 | `docker/cg-datanode2/up = 0` in the window ending 14:55:50 (+8 s); `hdfs/datanode2/endpoint_up = 0`, status `unavailable`; `live_datanodes.min = 1` from the window ending 14:56:50 (+68 s); `under_replicated_blocks.max = 69` | live=2, under-replicated=0 after 15 s; live_datanodes back to 2.00 in the window from 14:58:30 |
| S2 CPU overload, 4 × `yes` on `cg-spark-worker-1` (2-CPU limit) | 14:06:49 → 14:08:49 (120 s) | worker-1 196–202 % in `docker stats`, worker-2 < 46 % | `cpu_pct.avg` 197.5–198.0 (% of one core), `cpu_limit_pct.avg` up to 99.0 %; first window avg > 85 % ends +41 s; worker-2 window avg < 50 % | stressors gone 2 s after restore; worker-1 < 50 % in the following windows |
| S3 Kafka lag (consumer slowed to 200 ms/msg) | 14:04:25 → 14:06:25 (120 s) | lag 0 → 2,346 messages (≈ +100 per 5 s) | `lag.max` rises window by window to 2,328; first window > 1000 ends +55 s; monitoring writer lag stayed 0 | lag < 100 after 10 s; window max back to ≈ 20 |

The monitoring pipeline kept producing every window during each incident. From 14:55 to 15:05 there were 66 consecutive `live_datanodes` windows with no gap, and the HDFS workload kept succeeding (one put took 17.7 s while the DataNode was being declared dead). During S2 the streaming executor on worker-1 competed with the stressor: Spark batch time rose from about 1.43 s to about 1.8 s, with no backlog.

An earlier S1 run (14:09:39) was interrupted when the user stopped the tool call. The container was restarted at 14:11:23. That run is marked `interrupted` in `injections` and is excluded.

## 7. Persistence and restart behaviour

| Test | Result |
|------|--------|
| `docker kill cg-writer` (SIGKILL) + `docker restart cg-streaming`, then MongoDB stopped for 45 s | Writer logged `ServerSelectionTimeoutError, retry in 1s/2s…, offsets NOT committed` (5 retries), then resumed. Streaming resumed from its checkpoint (one catch-up batch of 1,938 rows, 11.5 s). 66 consecutive windows, no gap, 0 duplicate keys |
| Forced re-delivery: writer offsets on `cg.features` moved back by 3,000 (`kafka-consumer-groups --reset-offsets --shift-by -3000`) | Document count rose only by new windows. 3,000 docs now have `delivery_count = 2`; 0 duplicate (window, source, entity, metric) keys |
| Smoke test restart step (writer SIGKILL + streaming restart) | no duplicates, no window gap, new windows after restart |

Storage after about 4 h of operation: 448,090 raw measurements and 218,125 feature documents. On disk: 24.6 MB of data storage plus 13.9 MB of indexes; the uncompressed data size is 126 MB. TTLs: raw data 48 h, features 14 days.

## 8. Resources

| Moment | Containers | Memory (sum of `docker stats`) | CPU (sum) | Windows free RAM | vmmemWSL |
|--------|-----------|-------------------------------|-----------|------------------|----------|
| Phase 0 stack only (12:15) | 13 | ≈ 4.5 GiB | < 5 % | 4.15 GB before Docker started | 4.9 GB |
| Full Phase 1 pipeline (15:07) | 19 | 5,858 MiB | 56.9 % of 2,000 % | 0.81 GB | 4.7 GB |
| After train-01 (16:08) | 19 | 5,940 MiB | 66.6 % of 2,000 % (streaming driver ≈ 48 %) | 1.59 GB | 4.7 GB |

Spark cores: 4/4 used, with exactly 2 for `cg-spark-workload` and 2 for `cg-streaming-aggregate`. Worker memory with two executors: 1.03–1.15 GiB, so the worker limit was raised from 1.5 to 1.75 GiB. Windows commit charge reached 33.2 of 34.4 GB at 15:07: the host is close to its limit because of other applications.

## 9. Normal-traffic recording `train-01`

`scripts/record_normal.py --run-id train-01 --split train --minutes 45`, run in the background, PID 25044.

- 15:20:40.9 → 16:05:43.1 UTC (45.0 min). Seeded intensity schedule (seed 2026), 5 min per block: 0.6, 1.0, 1.2, 1.2, 1.4, 1.6, 0.6, 0.8, 1.2.
- Pre-flight and 30 s guard checks: 0 violations, 0 contaminated rows. No injection was active.
- Export (`data/experiments/train-01/`): 213,563 raw measurements (0 duplicates), 105,732 feature rows, 267 windows (15:20:50 → 16:05:10, all fully inside the run), 396 series, 0 series with a missing window, 0 null std, 0 invalid events.
- Data-quality findings, reported without being hidden:
  - **One Docker API scrape timed out at 15:59:45** (`docker-api endpoint_up = 0`, status `timeout`, read timeout 2.5 s). That cycle has no per-container Docker metrics. As a result, the 3 windows 15:59:20–15:59:40 have `count = 5` instead of 6 for 277 Docker series, which accounts for all 831 incomplete rows. No zeros were inserted. Phase 2 must decide whether to keep these windows (`completeness = 0.83`) or drop them.
  - The intensity levels are planned variation. They should be seen in the data (e.g. Kafka produce rate, HDFS write rate); this still has to be confirmed during dataset review.

Isolation Forest has not been trained.

## 10. Known limitations

- The streaming job runs on the monitored Spark cluster, so a CPU incident on worker-1 also slows the monitor slightly (§6). `CG_STREAMING_MASTER=local[2]` is a configured fallback but has not been tested.
- Raw measurements in MongoDB are at-least-once; exports dedupe them. Features are idempotent.
- The writer's connection string, including the password, is visible in `docker inspect cg-writer` and through the proxy's `/containers/{id}/json`. This is acceptable at lab level; not suitable for production.
- `cg_app` lacks `collMod`, so the raw TTL can only be changed by an administrator.
- One host, one session of data, small number of injections.
