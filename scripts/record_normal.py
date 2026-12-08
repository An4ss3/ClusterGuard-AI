"""Normal-traffic recording (e.g. train-01). Host side, uses .venv and the docker CLI.

  python scripts/record_normal.py --run-id train-01 --split train --minutes 45

1. Pre-flight: refuses to start if the cluster is not in its normal state or an
   injection is active (MongoDB `injections`), or if the run id already exists.
2. Registers the experiment in MongoDB `experiments` (run_id, split, start/end, schedule).
3. Every 5 min applies a seeded intensity level (0.6..1.6) to the Kafka producer,
   HDFS workload and Spark workload via expiring /tmp/cg_intensity.json files
   (normal variation, recorded in the schedule).
4. Guard checks every 30 s; any violation is logged with its time (windows overlapping
   a violation are flagged `contaminated` in the export, never silently kept).
5. At the end, exports raw measurements and features *fully inside* [start, end] to
   data/experiments/<run_id>/ and writes a data-quality summary.
"""
from __future__ import annotations

import argparse
import gzip
import json
import random
import subprocess
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evidence import ENV, ROOT, mongo_db  # noqa: E402
from inject import ALLOW, lag_state, nn_state  # noqa: E402
from keepawake import SuspendDetector, keep_awake, release  # noqa: E402

LEVELS = [0.6, 0.8, 1.0, 1.0, 1.2, 1.4, 1.6]
BLOCK_S = 300
INTENSITY_TARGETS = {"cg-kafka-producer": "/tmp/cg_control.json",   # producer reads intensity from its control file
                     "cg-hdfs-workload": "/tmp/cg_intensity.json",
                     "cg-spark-workload": "/tmp/cg_intensity.json"}


def now():
    return datetime.now(timezone.utc)


def log(msg):
    print(f"[{now():%Y-%m-%dT%H:%M:%SZ}] {msg}", flush=True)


def sh(*args, timeout=30):
    r = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout)
    return r.returncode, r.stdout.strip()


def guard() -> list[str]:
    """Return a list of violations of the 'normal operation' assumption."""
    v = []
    try:
        s = nn_state()
        if s["live"] != 2 or s["dead"] != 0:
            v.append(f"hdfs live={s['live']} dead={s['dead']}")
    except Exception as exc:
        v.append(f"namenode unreachable: {exc}")
    try:
        import urllib.request
        m = json.load(urllib.request.urlopen(f"http://127.0.0.1:{ENV.get('CG_PORT_SPARK_UI', '8090')}/json/", timeout=5))
        if m["aliveworkers"] != 2:
            v.append(f"spark alive_workers={m['aliveworkers']}")
    except Exception as exc:
        v.append(f"spark master unreachable: {exc}")
    rc, out = sh("docker", "ps", "-a", "--filter", "label=com.docker.compose.project=clusterguard",
                 "--format", "{{.Names}} {{.State}} {{.Label \"cg.monitor\"}}")
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 2 and (len(parts) < 3 or parts[2] != "false") and parts[1] != "running":
            v.append(f"container {parts[0]} {parts[1]}")
    rc, out = sh("docker", "exec", ALLOW["cpu"], "bash", "-c", "pgrep -c -x yes || true")
    if out not in ("", "0"):
        v.append(f"cpu stressor processes on {ALLOW['cpu']}: {out}")
    rc, out = sh("docker", "exec", ALLOW["kafka-lag"], "python", "-c",
                 "import json,time;c=json.load(open('/tmp/cg_control.json'));print(c.get('mode') if time.time()*1000<c['expires_at_ms'] else 'normal')")
    if rc == 0 and out not in ("normal", ""):
        v.append(f"kafka consumer control mode={out}")
    try:
        if lag_state()["lag"] > 1000:
            v.append("kafka lag > 1000")
    except Exception as exc:
        v.append(f"kafka lag unavailable: {exc}")
    if mongo_db().injections.find_one({"status": "active"}):
        v.append("active injection in MongoDB")
    return v


def set_intensity(level: float, ttl_s: int):
    exp = int((time.time() + ttl_s) * 1000)
    for container, path in INTENSITY_TARGETS.items():
        payload = {"mode": "normal", "intensity": level, "expires_at_ms": exp}
        py = f"import json; json.dump({payload!r}, open('{path}', 'w'))"
        rc, _ = sh("docker", "exec", container, "python3" if container != "cg-kafka-producer" else "python", "-c", py)
        if rc != 0:
            log(f"WARNING could not set intensity on {container}")


def export(db, run_id, start, end, violations, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    feats = list(db.features.find({"window_start": {"$gte": start}, "window_end": {"$lte": end}, "source": {"$ne": "test"}}, {"kafka": 0}))
    bad = []
    for v in violations:
        t1 = datetime.fromisoformat(v["t"])
        t0 = datetime.fromisoformat(v.get("gap_start", v["t"]))
        while t0 <= t1:
            bad.append((t0, v))
            t0 += timedelta(seconds=10)
        bad.append((t1, v))
    n_contaminated = 0
    for f in feats:
        f["contaminated"] = any(f["window_start"] - timedelta(seconds=30) <= t <= f["window_end"] + timedelta(seconds=30)
                                for t, _ in bad)
        n_contaminated += f["contaminated"]
    with gzip.open(out_dir / "features.jsonl.gz", "wt", encoding="utf-8") as fh:
        for f in feats:
            fh.write(json.dumps(f, default=str) + "\n")
    raw_n, seen, dups = 0, set(), 0
    with gzip.open(out_dir / "raw.jsonl.gz", "wt", encoding="utf-8") as fh:
        for r in db.metrics.find({"ts": {"$gte": start, "$lt": end}, "meta.source": {"$ne": "test"}}, {"_id": 0}).sort("ts", 1):
            key = (r["ts"], r["meta"]["source"], r["meta"]["entity"], r["meta"]["metric"])
            if key in seen:      # raw time-series is at-least-once; dedupe on export
                dups += 1
                continue
            seen.add(key)
            fh.write(json.dumps(r, default=str) + "\n")
            raw_n += 1

    windows = sorted({f["window_start"] for f in feats})
    gaps = [(a.isoformat(), b.isoformat()) for a, b in zip(windows, windows[1:]) if (b - a).total_seconds() != 10]
    expected_n = max(0, int(((end - start).total_seconds() - 30) // 10))
    series = defaultdict(set)
    for f in feats:
        series[(f["source"], f["entity"], f["metric"])].add(f["window_start"])
    expected_windows = len(windows)
    incomplete = [s for s, ws in series.items() if len(ws) < expected_windows]
    summary = {
        "run_id": run_id, "start": start.isoformat(), "end": end.isoformat(),
        "duration_min": round((end - start).total_seconds() / 60, 1),
        "raw_measurements": raw_n, "raw_duplicates_removed": dups,
        "feature_rows": len(feats), "windows": expected_windows, "windows_expected_from_duration": expected_n,
        "window_gaps": gaps, "complete_run": not gaps and expected_windows >= expected_n - 2,
        "first_window": windows[0].isoformat() if windows else None,
        "last_window": windows[-1].isoformat() if windows else None,
        "series": len(series),
        "series_missing_some_windows": len(incomplete),
        "examples_missing": [f"{s}:{e}:{m} ({len(series[(s, e, m)])}/{expected_windows})" for s, e, m in sorted(incomplete)[:15]],
        "feature_rows_incomplete_samples": sum(1 for f in feats if f.get("expected_count") and f["count"] < f["expected_count"]),
        "feature_rows_std_null": sum(1 for f in feats if f.get("std") is None),
        "endpoint_down_rows": sum(1 for f in feats if f["metric"] == "endpoint_up" and f["min"] < 1),
        "invalid_event_rows": sum(1 for f in feats if f["metric"] == "invalid_events"),
        "contaminated_rows": n_contaminated, "guard_violations": len(violations),
        "entities_by_source": {s: sorted({f["entity"] for f in feats if f["source"] == s})
                               for s in sorted({f["source"] for f in feats})},
        "rows_by_source": dict(Counter(f["source"] for f in feats)),
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--split", choices=["train", "calib", "test"], default="train")
    ap.add_argument("--minutes", type=float, default=45)
    ap.add_argument("--seed", type=int, default=2026)
    a = ap.parse_args()
    db = mongo_db()
    if db.experiments.find_one({"run_id": a.run_id}):
        raise SystemExit(f"run_id {a.run_id} already exists; choose a new id")
    v = guard()
    if v:
        raise SystemExit(f"pre-flight failed, not recording: {v}")
    rng = random.Random(a.seed)
    n_blocks = max(1, int(a.minutes * 60 // BLOCK_S))
    schedule = [{"block": i, "offset_s": i * BLOCK_S, "intensity": rng.choice(LEVELS)} for i in range(n_blocks)]
    start = now()
    planned_end = start + timedelta(minutes=a.minutes)
    db.experiments.insert_one({"run_id": a.run_id, "split": a.split, "type": "normal-only", "status": "recording",
                               "run_start": start, "planned_end": planned_end, "seed": a.seed,
                               "intensity_schedule": schedule, "injections": [], "guard_violations": []})
    log(f"RUN {a.run_id} split={a.split} start={start.isoformat()} planned_end={planned_end.isoformat()} blocks={n_blocks}")
    violations, block_i, next_guard = [], -1, 0.0
    log(f"keep-awake request: {keep_awake()}")
    susp = SuspendDetector(20)
    try:
        while now() < planned_end:
            gap = susp.tick()
            if gap:
                item = {"t": now().isoformat(), "violation": f"host suspended or loop frozen for {gap:.0f} s",
                        "gap_start": (now() - timedelta(seconds=gap)).isoformat()}
                violations.append(item)
                log(f"GUARD VIOLATION {item['violation']}")
            elapsed = (now() - start).total_seconds()
            b = min(int(elapsed // BLOCK_S), n_blocks - 1)
            if b != block_i:
                block_i = b
                lvl = schedule[b]["intensity"]
                set_intensity(lvl, BLOCK_S + 60)
                schedule[b]["applied_at"] = now().isoformat()
                log(f"block {b + 1}/{n_blocks} intensity={lvl}")
            if time.time() >= next_guard:
                next_guard = time.time() + 30
                for msg in guard():
                    item = {"t": now().isoformat(), "violation": msg}
                    violations.append(item)
                    log(f"GUARD VIOLATION {msg}")
            if int(elapsed) % 300 < 5:
                n = db.features.count_documents({"window_start": {"$gte": start}})
                log(f"progress {elapsed / 60:.1f}/{a.minutes} min, feature rows so far={n}, violations={len(violations)}")
            time.sleep(5)
        status = "recorded"
    except KeyboardInterrupt:
        status = "aborted"
        log("aborted by user")
    finally:
        set_intensity(1.0, 5)
        release()
    end = now()
    gap = susp.tick()
    if gap:
        violations.append({"t": end.isoformat(), "violation": f"host suspended or loop frozen for {gap:.0f} s",
                           "gap_start": (end - timedelta(seconds=gap)).isoformat()})
        log(f"GUARD VIOLATION host suspended or loop frozen for {gap:.0f} s")
        status = "invalid"
    log("waiting 60 s so that the last windows pass the watermark and reach MongoDB")
    time.sleep(60)
    summary = export(db, a.run_id, start, end, violations, ROOT / "data" / "experiments" / a.run_id)
    db.experiments.update_one({"run_id": a.run_id}, {"$set": {
        "status": status, "run_end": end, "intensity_schedule": schedule,
        "guard_violations": violations, "summary": summary}})
    if not summary["complete_run"]:
        status = "invalid"
        db.experiments.update_one({"run_id": a.run_id}, {"$set": {"status": status}})
    log(f"DONE status={status} summary: {json.dumps({k: summary[k] for k in ('duration_min', 'raw_measurements', 'feature_rows', 'windows', 'windows_expected_from_duration', 'complete_run', 'series', 'series_missing_some_windows', 'contaminated_rows', 'guard_violations')})}")


if __name__ == "__main__":
    main()
