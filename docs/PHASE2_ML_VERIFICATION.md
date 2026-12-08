# ClusterGuard AI — Phase 2/3 Verification Record (dataset, anomaly detection, live integration)

Dates: 2026-12-07 18:10 → 2026-12-08 00:30 UTC. All figures come from commands run in that period. Credentials are redacted.
Raw data and logs: `data/experiments/`, `data/evidence/` (not versioned). Versioned artifacts: `results/`, `models/if-v1/manifest.json`.

## 1. Git history and publication audit

Run with `scripts/publication_audit.ps1`. The procedure is in `docs/PUBLICATION_CHECKLIST.md`; the log is `data/evidence/publication_audit.log`.

- No remote; nothing pushed. 1 branch (`main`), 0 tags, 0 stashes, 0 unreachable objects, 2 commits.
- Gitleaks v8.30.1, history mode, `--redact`: **no leaks in 2 commits**. Working-directory mode: 10 hits, all in files never committed (`.env` ×2, `.venv/` ×8 package test fixtures).
- The real `.env` password values do not appear in any commit. No `.env`, data, logs, checkpoints, caches or model binaries in history (41 paths). No object larger than 500 KB.
- No local Windows path, user name, e-mail, private-key header, cloud token or private IP in file contents. All 8 MongoDB URIs are templated.
- Commit metadata: the author's personal e-mail address (not repeated here) on both commits. This is a personal address; changing it requires a history rewrite, which was **not** done (it needs your approval; see the checklist).
- Reused lab material: standard Hadoop properties from the TP-Hadoop lab; no TP code or data. The licenses of all dependencies and images are listed in the checklist; nothing is redistributed.

No secret was found, so no credential rotation is required.

## 2. Docker API proxy

The collector called `/containers/{id}/json` only to read `NanoCpus` (CPU limit) and `RestartCount`. That endpoint returns `Config.Env`, which contains the MongoDB password of the writer and the detector.

Change: the CPU limit now comes from the compose label `cg.cpu_limit` (part of the list response), `restart_count` was dropped, and the proxy no longer allows `/containers/{id}/json`.

Re-test from inside `cg-collector` (`data/evidence/proxy_tests_phase2.log`):

| Request | Status |
|---------|--------|
| GET `/_ping`, `/containers/json`, `/containers/{id}/stats?stream=false&one-shot=true` | 200 |
| GET `/containers/{id}/json`, `/v1.47/containers/{id}/json`, `/containers/{id}/json/`, `/containers/json/../{id}/json`, `/containers/%2e%2e/{id}/json` | 403 |
| GET streaming stats, `/top`, `/logs`, `/archive`, `/export`, `/attach/ws`, `/images/json`, `/volumes`, `/info`, `/networks` | 403 |
| POST `/stop`, `/exec`, `/containers/create`; DELETE container | 403 |

The list response contains no `Env` or `Config`. Residual lab-level exposure: the list still returns labels, mount points and the container command line (no secrets in this project). Anyone with Docker access on the host can still read the environment with `docker inspect`.

Side effect: after a Docker Desktop restart, cgroup block-I/O counters are no longer reported (`blk_read_kbps`, `blk_write_kbps`). Together with the removed `restart_count`, runs after 18:30 have 377 series instead of 396. None of these metrics is a model feature.

## 3. Dataset: train-01 frozen

The original exports are unchanged and set read-only. SHA-256:

| File | SHA-256 |
|------|---------|
| features.jsonl.gz | `2a06bd24e91a77c9209ee7dba1411c94bc67c0011e5a2af104fe04d548945947` |
| raw.jsonl.gz | `0ca78ced5d0075da87af74e095e6ca84122b9d3e9aa63d2c82858964f19cc050` |
| summary.json | `9a28908c4298e7d470192fb8889c70e1efdbfa8699de1e0bd43e13f950ac0708` |

Verified: 213,563 raw measurements, 105,732 feature rows, 267 windows, 396 series, 0 contaminated rows, exactly 396 rows per window. The single Docker timeout affects the windows 15:59:20, 15:59:30 and 15:59:40 (831 rows, all with `count = 5`).

Clean dataset (`train-01-clean-v1`): these 3 windows are removed for **all** series, leaving **264 windows and 104,544 feature rows** (asserted in `scripts/train_model.py dataset`). One ML observation = one window. Consecutive windows overlap by 20 s, so the 264 windows are correlated observations covering about 44 min. They are not 264 independent samples.

The manifest is in `results/dataset_manifest.json`: hashes, selection criteria, counts, feature names and per-feature statistics. The readable summary is `results/dataset_quality.md`.

## 4. Feature matrix and model

There are three subsystem models, so units are never mixed across subsystems and an alert names the subsystem. Features were chosen by domain knowledge, before any test data existed (`app/cg/mlfeatures.py`):

| Subsystem | Features (window statistic) |
|-----------|-----------------------------|
| compute | `cpu_limit_pct` avg and min for `cg-spark-worker-1` and `cg-spark-worker-2` (% of the worker's 2-CPU limit) |
| hdfs | `nn_last_contact_s` max for datanode1 and datanode2 (NameNode view), `under_replicated_blocks` max, NameNode `total_load` avg, NameNode container `cpu_pct` avg |
| kafka | workload group `lag` max and change, `consume_rate − produce_rate` avg, `produce_rate` avg |

- **Excluded from the features:** identifiers, timestamps, run ids, labels, and the binary availability states (`up`, `endpoint_up`, `live_datanodes`, `alive_workers`). Those states are constant in normal traffic, so a tree could never split on them; they feed the rules instead.
- **Missing data:** the training matrices have 0 missing values. At inference a missing feature is replaced by the training median and listed in the output. If more than 50 % of a subsystem's features are missing, that subsystem is reported as not scored.
- **Model:** `IsolationForest(n_estimators=200, max_samples="auto", contamination="auto", max_features=1.0, bootstrap=False, random_state=42)`, scikit-learn 1.9.1, Python 3.13 (host) and 3.11 (container).
- **Preprocessing:** none for the forest, which is invariant to per-feature linear scaling. Mean and std are stored only to report z-scores in alert explanations.
- **Score:** `−score_samples(x)`, in (0, 1], higher = more anomalous. It is **not** a probability.
- **Training score ranges** (p50 / max): compute 0.374 / 0.867, hdfs 0.340 / 0.737, kafka 0.463 / 0.665.

## 5. Calibration (normal traffic only)

| Run | Outcome |
|-----|---------|
| calib-01 | **invalid**: the laptop entered Modern Standby 19:11:52–19:29:25 ("battery drain budget exceeded") after 6 min; 38 windows |
| calib-02 | **invalid**: Modern Standby again after 6 min (idle timeout on battery); 43 windows |
| calib-03 | valid: 23:00:58 → 23:20:58 (20.0 min), seed 11, intensity blocks 1.0/1.6/…, **118 windows** of 117 expected, 0 gaps, 0 guard violations |

Fixes made after the two invalid runs: the recorders now ask Windows to keep the system and the display awake while they run (`SetThreadExecutionState`; no power settings changed), detect wall-clock gaps, and mark a run invalid when windows are missing. Invalid runs are kept, read-only, and never used.

- **Threshold objective:** window-level false-positive rate ≤ 1 % per subsystem on calibration data. With n = 118 this allows 1 window above the threshold: threshold = 2nd-highest calibration score.
- **Thresholds:** compute **0.5167**, hdfs **0.7223**, kafka **0.6204**. The calibration maxima were 0.5218 / 0.7245 / 0.6255.
- **ML alert definition** (fixed before testing): score > threshold in 2 consecutive windows of the same subsystem.
- **Rule thresholds adjusted on calib-03** (allowed by the protocol; `rules-v1.1`): R2 fired on 6 normal windows and R6 on 14. The cause is the 30 s / 10 s window overlap: a single brief under-replication (≤ 2 blocks) or lag increase shows up in several consecutive windows, so a consecutive-window requirement does not filter it. Changes: R2 needs > 5 under-replicated blocks (was > 0); R6's "rising" branch needs lag > 100 (was > 0; calib maximum 42). After the change: 0 rule hits on calib-03.
- **Frozen:** `models/if-v1/manifest.json`, `frozen_at` 2026-12-07T23:24Z, artifact sha256 `fdf55732f849…`. `test-01` started at 23:26:10, after the freeze; its experiment record stores the hash.

In-sample sanity check on calib-03 (not a test result): rules 0/118 windows; ML 3/118 windows (2.5 %, one window per subsystem by construction); 0 ML alerts.

## 6. Independent evaluation: test-01

`scripts/run_test.py --run-id test-01 --seed 2027`, 23:26:10 → 00:10:58 UTC. Shuffled schedule: 6 min of normal traffic, then 6 fresh injections, each followed by 4 min of normal traffic. Ground truth is the injector timestamps (`injections`, run_id `test-01`). The windows and raw availability events were replayed through the same `DetectorCore` as the live service (`scripts/evaluate.py`).

Dataset: **265 windows** (265 expected, 0 gaps, run status `recorded`): 127 normal, 102 anomalous (cpu 39, datanode 30, kafka-lag 33), 36 transition windows excluded. Normal time is 0.353 h (21 min).

Labels: a window is anomalous if it overlaps [t_inject, t_restore]. It is a transition window if it overlaps (t_restore, max(t_restore + 60 s, t_recovered)].

### Window level (all incidents vs normal)

| Detector | TP | FP | FN | TN | Precision | Recall | F1 | FPR (normal windows) |
|----------|----|----|----|----|-----------|--------|----|----------------------|
| Rules R1–R7 | 83 | 0 | 19 | 127 | 1.000 | 0.814 | 0.897 | 0.000 |
| Isolation Forest (score > threshold) | 81 | 12 | 21 | 115 | 0.871 | 0.794 | 0.831 | 0.094 |
| IF alert (2 consecutive windows) | 73 | 6 | 29 | 121 | 0.924 | 0.716 | 0.807 | 0.047 |
| Combined (rules OR IF) | 99 | 12 | 3 | 115 | 0.892 | 0.971 | 0.930 | 0.094 |

Recall per incident type:

| Detector | CPU overload | DataNode down | Kafka lag |
|----------|--------------|---------------|-----------|
| Rules | 0.692 | 0.967 | 0.818 |
| Isolation Forest | 0.974 | 0.367 | 0.970 |
| Combined | 0.974 | 0.967 | 0.970 |

Isolation Forest per subsystem, scored against its own incident type and the normal windows:

| Subsystem | Precision | Recall | FPR |
|-----------|-----------|--------|-----|
| compute | 0.78 | 0.97 | 0.087 (11 of 127 normal windows) |
| hdfs | 1.00 | 0.37 | 0.000 |
| kafka | 0.97 | 0.97 | 0.008 |

Confusion matrices: `results/eval/test-01/confusion_matrices.png`. Score timeline with ground truth: `results/eval/test-01/scores_timeline.png`.

### Episode level (6 episodes)

Detection = a signal of the expected subsystem in [t_inject, t_restore + 60 s]. Delay = alert availability time − t_inject. Availability time is when the window's features were first written to MongoDB, or, for raw availability events, the collector timestamp (a lower bound; the live value is in §7).

| Episode | Fast rules | Window rules | Isolation Forest | Combined | Incident resolved after restore |
|---------|-----------|--------------|------------------|----------|-------------------------------|
| kafka-lag, slow, 121 s | – | +71 s | +51 s | +51 s | 80 s |
| cpu, 180 s | – | +72 s | (+3 s)* | (+3 s)* | 82 s |
| datanode, 121 s | +4 s | +40 s | +50 s | +4 s | 79 s |
| kafka-lag, pause, 151 s | – | +69 s | +59 s | +59 s | 78 s |
| cpu, 151 s | – | +77 s | +57 s | +57 s | 76 s |
| datanode, 121 s | +2 s | +43 s | +53 s | +2 s | 83 s |

The fast rules are availability rules, so they do not apply to CPU or lag incidents. All 6 episodes were detected by the rules and by Isolation Forest.

\* **CPU episode 1 is not a genuine fast ML detection.** The compute score was already above the threshold from 23:37:10, about 70 s *before* the injection at 23:38:19. That opened an ML false-alarm incident at 23:37:21 (score 0.526 vs threshold 0.517), and the signal simply continued into the incident. The clean ML delay for CPU is the second episode: +57 s.

Two definitions of episode detection (`results/eval/test-01/episodes_onset.json`, Phase 4): *coverage* (table above) and *post-onset*, which does not credit a method already alerting before the injection. Under post-onset, IF detects **5/6** episodes (CPU episode 1 is not counted) and the hybrid detector's CPU-1 delay is 72 s (R4). Rules: 6/6 under both.

False-alarm incidents during normal traffic: **rules 0**; **Isolation Forest 1** (the one above), i.e. 2.8 per hour over 21 min of normal time. That rate rests on a single event, so it is a very rough figure.

### Reading of the results

- **DataNode shutdown:** the rules are clearly better. The fast availability rules alert in 2–4 s; Isolation Forest needs about 50 s, because the feature it relies on (`nn_last_contact_s`) only grows past its normal range after about 30 s, and its window recall is 0.37. IF does **not** outperform the rules here.
- **CPU overload and Kafka lag:** Isolation Forest reacted earlier than the threshold rules (+51 to +59 s vs +69 to +77 s) and had higher window recall (0.97 vs 0.69 / 0.82). R4 needs two windows whose 30 s average exceeds 85 %, and R6 waits for lag > 1,000 messages. Lower rule thresholds would close part of this gap; this was not tested.
- **False positives:** the price of Isolation Forest is false positives on the compute subsystem (window FPR 8.7 %, against 0.8 % on calibration). The normal Spark workload produces CPU bursts close to the threshold. Calibrating on 20 min of data underestimated this variability.
- **Combination:** OR-ing the two detectors gives the best recall (0.97) and F1 (0.93), at the false-positive rate of IF.
- **Scope:** one host, one evening, 6 episodes, 102 correlated anomalous windows. These are observations on this testbed, not statistically general results.

## 7. Live detector (cg-detector)

The detector runs as a service (`app/cg/detector.py`, image `clusterguard/app:1`, 256 MB / 0.5 CPU, read-only filesystem). It consumes `cg.features` (group `cg-detector`, manual commit after MongoDB writes) and `cg.metrics.raw` (group `cg-detector-fast`). It loads the frozen artifacts read-only from `./models`. It writes:

- `detections`: one document per window, `_id = window_start` (upsert). Contains rule hits, per-subsystem score, threshold, anomaly flag, consecutive-window streak, missing features, top z-scores, `available_at`, `processed_at`, model and rules version, and observed key metrics.
- `incidents`: one per subsystem episode, `_id = "<subsystem>|<start_ms>"`. Contains status, start, `detected_at`, `first_fast_at`, `first_rule_at`, `first_ml_at`, method (`rule`/`ml`/`both`), severity, rules, types, targets, ML max score and threshold with top features, observed metrics, probable cause, recommendation and `resolved_at`.

Live checks (run id `live-01`, separate from the evaluation; logs `data/evidence/live_*.log`):

| Check | Result |
|-------|--------|
| DataNode stop 00:16:04 → 00:18:04 | incident `hdfs\|1796688965000` opened at 00:16:09 (**+5.0 s**, fast rules R3 + EP, then R1, R2); IF joined at +107 s → method `both`, severity critical, cause `datanode_down (cg-datanode2, datanode2, namenode)`, top feature `nn_last_contact_s` (z = 755) |
| Fast-path latency | 4.0 s from the collector cycle timestamp to the incident. The collector publishes a cycle only after all scrapes finish, and the failing DataNode scrape waits for its 2.5 s timeout |
| Recovery | incident resolved 97 s after restore (2 clear windows plus window latency) |
| CPU overload 00:20:28 → 00:22:59 (150 s) | incident `compute\|1796689220000` opened by IF at **+62 s**; R4 at +82 s → `both`; cause `cpu_overload (cg-spark-worker-1)`; resolved 92 s after restore |
| Restart while an incident was open | `docker restart cg-detector` at 00:22:01. The log shows "reloaded 1 open incidents"; the same incident was updated and then resolved, with no duplicate. 59 `detections` documents, 59 unique ids; 2 incidents in total |

## 8. Resources

- With the detector running (00:25): 20 containers, 5,952 MiB total (detector 163 MiB), CPU 9.8 % of 2,000 %. vmmemWSL 6.5 GB.
- Windows: 0.51–0.64 GB free memory during the session, commit charge up to 28.0 / 31.3 GB.
- The `clusterguard/app:1` image grew from 213 MB to 585 MB (scikit-learn, numpy, scipy).
- YARN stayed enabled; lightweight mode was not needed. No host application was closed.

## 9. Tests

`pytest`: **46 passed**. 7 new tests in `tests/test_detection.py` cover the feature vector order, derived features and missing values; the absence of identifier and availability features; the threshold rule; score direction and the not-scored policy; rules R1, R4 and R6; fast rules; and the incident lifecycle (open, both, resolve, unique ids). The Phase 1 tests are unchanged and pass.

## 10. Limitations

- The incidents are synthetic and controlled, on one machine. The normal traffic is a synthetic workload with seeded intensity variation.
- Calibration used 20 min of data (118 windows), so the FPR granularity is about 1 %. Test FPR for compute was higher than on calibration.
- Window overlap makes the window-level metrics optimistic about effective sample size.
- Alert availability offline uses MongoDB write times; the live detector adds 0–15 s (window completion check) for window-based signals.
- The laptop's Modern Standby invalidated two calibration runs. Long runs need AC power and must not be left idle on battery.
- Rule thresholds R2 and R6 were adjusted on calibration data; the rule baseline is therefore "calibrated rules", not the untouched v1.
