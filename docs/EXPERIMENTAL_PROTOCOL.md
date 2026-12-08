# ClusterGuard AI — Experimental Protocol

Goal: compare a rule-based baseline with Isolation Forest on real injected incidents, with no leakage and no invented results.

## 1. Runs and data splits

All splits are separate runs in time. No window is shared between splits. Each run is registered in `experiments` before it starts.

| Run | Split | Content | Minimum length | Used for |
|-----|-------|---------|----------------|----------|
| `train-01` | train | Normal operation only (all workloads on, no injection) | 45 min (≈ 270 windows) | Fit `StandardScaler` + Isolation Forest |
| `calib-01` | calib | 10 min normal, then 1 injection of each scenario, 5 min normal between them | ≈ 35 min | Choose IF threshold; check rule thresholds |
| `test-01` | test | 10 min normal, then 2 injections of each scenario in shuffled order (seeded), different durations | ≈ 60 min | Final metrics only, once |

Normal runs are recorded with `scripts/record_normal.py`: pre-flight checks, a seeded intensity schedule (0.6–1.6 × the base workload in 5-minute blocks, applied through expiring intensity files to the Kafka producer, the HDFS workload and the Spark workload), guard checks every 30 s, and an export of only the windows that lie fully inside `[run_start, run_end]` (windows overlapping a boundary are never exported). Windows within ±30 s of a guard violation are flagged `contaminated`. Probe events (`source = test`) are excluded. Runs with split `dryrun` are tool tests and are never used.

Rules:
- Scaler, model, thresholds and feature list are frozen before `test-01` starts. Their version is stored in `models`.
- The test run is evaluated once. If a bug forces a change, a new test run `test-02` is recorded and both are reported.
- Sliding windows overlap (30 s / 10 s), so samples within a run are correlated. This is why splitting is done by run, not by random sampling.
- Contamination is not estimated from test data. Training uses normal-only data. The threshold is set on `calib-01`.

## 2. Incident scenarios (ground truth)

Injection is done only by `scripts/inject.py`. It accepts only the allow-listed containers below, enforces a maximum duration, refuses to start if another injection is active or the cluster is not normal, always restores in a `finally` block, and logs `t_inject`, `t_restore`, `t_recovered` and direct probe readings to the MongoDB collection `injections`. An injection whose injector process was killed is marked `interrupted` and excluded from evaluation.

| ID | Scenario | Target (allow-list) | Injection | Restore | Duration |
|----|----------|---------------------|-----------|---------|----------|
| S1 | DataNode shutdown and recovery | `cg-datanode2` | `docker stop cg-datanode2` | `docker start cg-datanode2`, wait for `live_datanodes == 2` | 120–240 s |
| S2 | Spark worker CPU overload | `cg-spark-worker-1` | `docker exec -d cg-spark-worker-1 bash -c 'for i in 1 2 3 4; do timeout <D> yes > /dev/null & done'` (worker limited to 2 CPUs) | Automatic via `timeout`; safety `pkill -x yes` | 120–240 s |
| S3 | Kafka consumer lag | `cg-kafka-consumer` | Expiring control file `/tmp/cg_control.json` in the consumer: `slow` (200 ms per message, default) or `pause` (partitions paused, group membership kept). The producer and the monitoring pipeline keep running. | Automatic at `expires_at_ms`, hard cap 300 s inside the consumer; the injector also writes `normal` and waits for lag < 100 | 120–240 s |

Labelling of a 30 s window `[ws, we)`:
- `anomalous` if it overlaps `[t_inject, t_restore]`.
- `transition` if it overlaps `(t_restore, t_restore + 60 s]` (recovery). Excluded from window metrics; alerts here are neither counted as true nor as false positives.
- `normal` otherwise.

## 3. Isolation Forest

- Features: cluster-level vector per window (ARCHITECTURE.md §6). The list is fixed after `train-01` and before calibration.
- Preprocessing: `StandardScaler` fitted on `train-01` only.
- Model: `IsolationForest(n_estimators=200, max_samples=256, contamination="auto", random_state=42)`, fitted on `train-01`.
- Threshold `τ` on `-score_samples` chosen on `calib-01`: the lowest value giving a false-positive rate ≤ 2 % on its normal windows. Event-level recall on calib is then reported (not optimized).
- Robustness check: results with 3 seeds (42, 7, 123). Mean and spread are reported.

## 4. Rule-based baseline

Thresholds are set from domain knowledge before any data is seen. They may be adjusted only on `calib-01`.

| Rule | Condition on a window | Severity | Type |
|------|-----------------------|----------|------|
| R1 | `hdfs.live_datanodes.min < 2` or `dead_datanodes.max > 0` | critical | datanode_down |
| R2 | `hdfs.under_replicated_blocks.max > 0` in 2 consecutive windows | warning | replication |
| R3 | `docker.up.min == 0` for any `cg-*` container | critical | container_down |
| R4 | `docker.cpu_pct.avg > 85` (of limit) on a Spark worker in 2 consecutive windows | warning | cpu_overload |
| R5 | `spark.alive_workers.min < 2` | critical | spark_worker_lost |
| R6 | `kafka.consumer_lag.max > 1000` or lag rising in 3 consecutive windows | warning | kafka_lag |
| R7 | `yarn.lost_nodes.max > 0` or `unhealthy_nodes.max > 0` | warning | yarn_node |

## 5. Metrics (computed on `test-01` by `scripts/evaluate.py`)

For each detector (rules, IF, rules OR IF):
- Window level: precision, recall, F1 on `anomalous` vs `normal` windows; confusion matrix.
- Event level: detection rate per scenario (injection detected if at least one alert during `[t_inject, t_restore + 60 s]`).
- Detection delay: first alert time − `t_inject` (median, max) per scenario.
- False alarms per hour on `normal` windows.

Reporting rules:
- Only numbers produced by `evaluate.py` from MongoDB data appear in the report. The raw output is kept in `results/`.
- Expected outcome stated in advance: rules R1/R3 will detect S1 almost immediately, because the rule reads the exact symptom. IF is not expected to beat rules there. The comparison of interest is S2/S3 and false-alarm rate. Whatever is measured is reported, including if rules win on every scenario.
- Limitations to state: single host, one session of data, small number of injections (n = 2 per scenario in test), correlated windows.

## 6. Safety

- Allow-list: `cg-datanode2`, `cg-spark-worker-1`, `cg-kafka-consumer`. Any other target is refused.
- Hard cap 300 s per injection; restore runs in `finally` and on Ctrl-C.
- `scripts/inject.py --restore-all` brings every allow-listed target back (start, unpause, `pkill -x yes`).
- No `docker rm`, no volume deletion, no change to non-`cg-*` containers.

## 7. Implementation decisions and deviations (Phase 2)

All decisions below were fixed before `test-01` started (model frozen 23:24Z, test start 23:26Z). They were written down afterwards.

- **Runs actually used:** train `train-01` (45 min), calibration `calib-03` (20 min; `calib-01` and `calib-02` were invalidated by host standby and never used), test `test-01` (6 injections, seed 2027). The Phase 1 trial injections and the `live-01` checks are not part of any metric.
- **Calibration length:** 20 min of normal traffic instead of the "10 min normal + one injection per scenario" plan. The thresholds are chosen on normal data only, so calibration contains no incidents.
- **Model:** one Isolation Forest per subsystem (compute, hdfs, kafka) with 4–5 features each (`app/cg/mlfeatures.py`), instead of a single 40-feature vector. Availability states are handled only by rules.
- **IF threshold:** per subsystem, window FPR ≤ 1 % on `calib-03` (2nd-highest calibration score). IF alert = 2 consecutive windows above the threshold.
- **Rules v1.1:** R2 > 5 under-replicated blocks, and the R6 "rising" branch requires lag > 100. Both were changed on `calib-03` because the v1 thresholds fired on normal traffic (window overlap repeats single blips). Fast availability rules on raw events: R3 (container up = 0), R1 (live_datanodes < 2), R5 (alive_workers < 2), EP (endpoint unavailable for 2 cycles).
- **Transition label:** (t_restore, max(t_restore + 60 s, t_recovered)].
- **Seeds:** the 3-seed robustness check (§3) was not run because of time.
