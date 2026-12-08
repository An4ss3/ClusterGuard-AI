# ClusterGuard AI — Demonstration Guide (5–7 min)

Target: Thursday 2026-12-10, morning. Rehearse once on Wednesday evening with the same laptop, **on AC power**.

## 0. Before the jury arrives (10 min ahead)

```powershell
cd <repo>
docker compose up -d                                              # ~2 min; skip if already running
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step preflight
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step dashboard     # opens http://127.0.0.1:8501
```

Preflight must print `PREFLIGHT OK` (all containers healthy, `restore-all` done, pipeline checks PASS) and `on AC power: True`.
Close the browser tabs you do not need. Keep a second tab on REPLAY ready:
`http://127.0.0.1:8501/?mode=replay&page=ai`.

Fallback if Docker or memory fails: `scripts\demo.ps1 -Step replay`. This starts the dashboard on the host (port 8502) from the versioned
`results/` artifacts, with no Docker and no MongoDB. It is clearly labelled **REPLAY — historical**.

## 1. Script (spoken + actions)

| Time | Show | Say / do |
|------|------|----------|
| 0:00–0:45 | **Overview** (LIVE) | "Real local cluster: HDFS 2 DataNodes, YARN, Spark 2 workers, Kafka, MongoDB — 21 containers. Collector every 5 s → Kafka → Spark Structured Streaming 30 s/10 s windows → rules + Isolation Forest → MongoDB → this dashboard." Point to the status cards, topology and freshness line. |
| 0:45–2:30 | **S1 DataNode** | Run `scripts\demo.ps1 -Step datanode -Duration 90`. Switch to **Incident Center**: an HDFS critical incident appears within **~5 s** (fast rules R3 + EP). After ~60 s the NameNode declares the DataNode dead (R1) and blocks become under-replicated (R2); IF joins (method `both`). The script restores automatically; the incident resolves ~1.5 min after restore. |
| 2:30–3:30 | **S2 CPU** | While S1 resolves: `scripts\demo.ps1 -Step cpu -Duration 90`. **AI Detection**: compute score rises above the frozen threshold 0.517 after ~40–60 s; R4 follows (2 windows > 85 %). Mention: "the score is a relative anomaly score, not a probability." |
| 3:30–4:30 | **S3 Kafka** | `scripts\demo.ps1 -Step kafka -Duration 90`. **Infrastructure → Kafka**: lag grows ~100 msg/5 s while production continues; the monitoring pipeline lag stays 0. Lag drains within ~10 s after restore. |
| 4:30–6:00 | **Experimental Evaluation** | Frozen test-01 results: rules P=1.00 R=0.81 FPR 0 %; IF P=0.87 R=0.79 FPR 9.4 %; hybrid R=0.97 F1=0.93 **FPR 9.4 %**. Rules win on DataNode loss (2–4 s vs ~50 s); IF reacted earlier on CPU and Kafka lag. CPU episode 1: the IF alert was already active before injection, so it is not counted as a post-onset detection (IF 5/6, hybrid 6/6 post-onset). Limits: one host, 6 episodes. |
| 6:00–6:30 | `scripts\demo.ps1 -Step verify` | HDFS live=2, Spark workers 2, no stressor, 0 active injections. |

Window detections need ~30–60 s by design (window + watermark). If a live incident is slow or the jury is short on time, switch to
**REPLAY**, choose *Jump to injection* (e.g. `cpu 23:38:19`) and press **Play** (30 s of recorded time every 2 s).
Say explicitly that this is the historical recording test-01.

Running scenarios back to back is safe: the injector refuses to start while another injection is active, and every scenario restores
itself (finally block, hard cap 300 s).

## 2. After the demo

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo.ps1 -Step cleanup   # restore-all + remove temporary control files
docker compose stop                                                       # keeps all data
```

## 3. Known demo pitfalls

- **Battery / idle:** Modern Standby suspends WSL and invalidates timing (seen twice in Phase 2). Stay plugged in and keep the screen on.
- **Memory:** the full stack uses ≈ 6.1 GiB in containers. If Windows has < 0.5 GB free, close the browser tabs you do not need, or
  stop YARN: `docker compose stop resourcemanager nodemanager hdfs-workload`. The YARN cards then show n/a, and its absence is flagged
  as an incident by the rules. Not needed for the 3 scenarios.
- **False alarms are real:** the compute model sometimes raises a warning incident during normal traffic. That is the 8.7 % compute
  FPR measured in test-01. Show it rather than hide it.
- **Docker Desktop restart:** if bind mounts fail with `mkdir /run/desktop/mnt/host/c: file exists`, quit Docker Desktop completely
  and start it again.
