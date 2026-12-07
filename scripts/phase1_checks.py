"""Phase 1 assertions used by scripts/smoke_phase1.ps1. Exit code 0 = PASS.

  python scripts/phase1_checks.py pipeline
  python scripts/phase1_checks.py incident datanode|cpu|kafka-lag   (latest restored injection)
  python scripts/phase1_checks.py restart
"""
from __future__ import annotations

import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evidence import mongo_db, tail_topic  # noqa: E402

FAILS = []


def check(name, ok, detail=""):
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")
    if not ok:
        FAILS.append(name)


def now():
    return datetime.now(timezone.utc)


def dup_keys(db, since=None):
    m = [{"$match": {"window_start": {"$gte": since}}}] if since else []
    r = list(db.features.aggregate(m + [
        {"$group": {"_id": {"w": "$window_start_ms", "s": "$source", "e": "$entity", "m": "$metric"}, "n": {"$sum": 1}}},
        {"$match": {"n": {"$gt": 1}}}, {"$count": "n"}], allowDiskUse=True))
    return r[0]["n"] if r else 0


def gaps(db, since, entity="namenode", metric="live_datanodes"):
    ws = sorted(d["window_start"] for d in db.features.find(
        {"entity": entity, "metric": metric, "window_start": {"$gte": since}}, {"window_start": 1}))
    return ws, [(a, b) for a, b in zip(ws, ws[1:]) if (b - a).total_seconds() != 10]


def pipeline():
    evs = tail_topic("cg.metrics.raw", 6)
    sources = {e["source"] for e in evs}
    check("1 collector publishes real metrics to cg.metrics.raw", len(evs) >= 300, f"({len(evs)} events in 6 s)")
    check("  all sources present", {"docker", "hdfs", "yarn", "spark", "kafka", "collector"} <= sources, str(sorted(sources)))
    bad = [(e["source"], e["entity"], e.get("status")) for e in evs if e["metric"] == "endpoint_up" and e.get("status") != "ok"]
    check("  all scrape targets ok", not bad, str(bad[:5]))
    fs = tail_topic("cg.features", 25)
    check("2-4 Spark emits feature windows to cg.features", len(fs) >= 300 and len({f["window_start"] for f in fs}) >= 2,
          f"({len(fs)} features, {len({f['window_start'] for f in fs})} windows in 25 s)")
    db = mongo_db()
    since = now() - timedelta(minutes=2)
    n = db.features.count_documents({"window_start": {"$gte": since}})
    check("5 MongoDB holds recent feature windows", n >= 1000, f"({n} feature docs with window_start in last 2 min)")
    r = db.metrics.count_documents({"ts": {"$gte": now() - timedelta(minutes=1)}})
    check("  MongoDB holds recent raw measurements (time-series)", r >= 1000, f"({r} in last minute)")
    check("  no duplicate feature keys", dup_keys(db) == 0)
    ws, g = gaps(db, now() - timedelta(minutes=10))
    check("  no missing windows in last 10 min (namenode/live_datanodes)", not g and len(ws) >= 50, f"({len(ws)} windows, gaps={len(g)})")


def incident(scenario):
    db = mongo_db()
    inj = db.injections.find_one({"scenario": scenario, "status": "restored"}, sort=[("t_inject", -1)])
    if not inj:
        check(f"injection {scenario} found", False)
        return
    t0, t1, rec = inj["t_inject"], inj["t_restore"], inj.get("t_recovered") or inj["t_restore"]
    print(f"  injection {inj['_id']} inject={t0:%H:%M:%S} restore={t1:%H:%M:%S} recovered={rec:%H:%M:%S}")
    deadline = time.time() + 120          # wait until post-recovery windows are in MongoDB
    while time.time() < deadline and not db.features.find_one({"window_start": {"$gte": rec + timedelta(seconds=40)}}):
        time.sleep(5)

    def feats(entity, metric, a, b):
        return list(db.features.find({"entity": entity, "metric": metric, "window_start": {"$gte": a - timedelta(seconds=30), "$lt": b}},
                                     sort=[("window_start", 1)]))
    during = lambda e, m: feats(e, m, t0, t1)                                        # noqa: E731
    after = lambda e, m: feats(e, m, rec + timedelta(seconds=30), rec + timedelta(seconds=90))  # noqa: E731
    first_detect = None
    if scenario == "datanode":
        d = during("namenode", "live_datanodes")
        hit = [f for f in d if f["min"] < 2]
        first_detect = hit[0]["window_end"] if hit else None
        check("7 DataNode stop: live_datanodes drops to 1", bool(hit), f"(min={min(f['min'] for f in d) if d else None})")
        up = during("cg-datanode2", "up")
        check("  container up=0 seen", any(f["min"] == 0 for f in up))
        ep = during("datanode2", "endpoint_up")
        check("  DataNode JMX endpoint_up=0 (service unavailable, not zero-filled)", any(f["min"] == 0 for f in ep))
        ur = during("namenode", "under_replicated_blocks")
        check("  under_replicated_blocks > 0", any(f["max"] > 0 for f in ur), f"(max={max((f['max'] for f in ur), default=None)})")
        a = after("namenode", "live_datanodes")
        check("  recovery: live_datanodes back to 2", bool(a) and all(f["min"] == 2 for f in a))
        detect_metric = ("cg-datanode2", "up")
        u = [f for f in up if f["min"] == 0]
        if u:
            print(f"  first window showing container up=0 ends {u[0]['window_end']:%H:%M:%S} "
                  f"(+{(u[0]['window_end'] - t0).total_seconds():.0f} s after injection); "
                  f"first window with live_datanodes<2 ends {first_detect:%H:%M:%S} (+{(first_detect - t0).total_seconds():.0f} s)"
                  if first_detect else "")
    elif scenario == "cpu":
        d = during("cg-spark-worker-1", "cpu_limit_pct")
        mx = max((f["avg"] for f in d), default=0)
        hit = [f for f in d if f["avg"] > 85]
        first_detect = hit[0]["window_end"] if hit else None
        check("8 CPU overload: worker-1 cpu_limit_pct window avg > 85 %", bool(hit), f"(max window avg={mx:.1f} %)")
        other = during("cg-spark-worker-2", "cpu_limit_pct")
        check("  worker-2 unaffected (window avg < 50 %)", all(f["avg"] < 50 for f in other))
        a = after("cg-spark-worker-1", "cpu_limit_pct")
        check("  recovery: worker-1 back below 50 %", bool(a) and all(f["avg"] < 50 for f in a))
    else:
        e = "cg-workload-consumer/cg.workload.events"
        d = during(e, "lag")
        hit = [f for f in d if f["max"] > 1000]
        first_detect = hit[0]["window_end"] if hit else None
        check("9 Kafka lag increases above 1000 messages", bool(hit), f"(max={max((f['max'] for f in d), default=None)})")
        a = after(e, "lag")
        check("  lag recovers (< 100 in windows after recovery)", bool(a) and all(f["max"] < 100 for f in a))
        mw = during("cg-mongo-writer/cg.metrics.raw", "lag")
        check("  monitoring pipeline not interrupted (writer lag < 5000 during incident)", all(f["max"] < 5000 for f in mw),
              f"(max={max((f['max'] for f in mw), default=None)})")
    if first_detect:
        print(f"  measurable in features: first qualifying window ends {(first_detect - t0).total_seconds():.0f} s after injection; "
              f"feature written to MongoDB ~31 s (p50) after window end")


def restart():
    db = mongo_db()
    t0 = now()
    subprocess.run(["docker", "kill", "cg-writer"], capture_output=True)
    subprocess.run(["docker", "restart", "cg-streaming"], capture_output=True)
    time.sleep(10)
    subprocess.run(["docker", "start", "cg-writer"], capture_output=True)
    print("  killed writer (SIGKILL), restarted streaming job, restarted writer; waiting 120 s")
    time.sleep(120)
    check("10 no duplicate feature keys after restarts", dup_keys(db) == 0)
    ws, g = gaps(db, t0 - timedelta(minutes=2))
    check("  feature windows continuous across restart", not g, f"(gaps={[(f'{a:%H:%M:%S}', f'{b:%H:%M:%S}') for a, b in g]})")
    check("  new windows written after restart", bool(ws) and ws[-1] > t0, f"(latest {ws[-1]:%H:%M:%S})" if ws else "")


if __name__ == "__main__":
    {"pipeline": pipeline, "incident": lambda: incident(sys.argv[2]), "restart": restart}[sys.argv[1]]()
    sys.exit(1 if FAILS else 0)
