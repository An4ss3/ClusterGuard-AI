"""Evidence and inspection tool (host side, uses .venv).

  python scripts/evidence.py raw-sample [--seconds 6]          raw events from cg.metrics.raw
  python scripts/evidence.py features-sample [--seconds 25]    feature records from cg.features
  python scripts/evidence.py mongo-summary                     collection counts, latest window, duplicates
  python scripts/evidence.py timeline ENTITY METRIC [--minutes 10] [--stat max]
  python scripts/evidence.py latency [--minutes 10]            window_end -> processed/written delays
  python scripts/evidence.py raw-timeline ENTITY METRIC [--minutes 10]

Credentials are read from .env and never printed.
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_env() -> dict:
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


ENV = load_env()
KAFKA = f"127.0.0.1:{ENV.get('CG_PORT_KAFKA', '9094')}"


def mongo_db():
    from pymongo import MongoClient
    uri = (f"mongodb://{ENV['CG_MONGO_APP_USER']}:{ENV['CG_MONGO_APP_PASSWORD']}@127.0.0.1:"
           f"{ENV.get('CG_PORT_MONGO', '27018')}/{ENV['CG_MONGO_DB']}?authSource={ENV['CG_MONGO_DB']}")
    return MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=5000)[ENV["CG_MONGO_DB"]]


def tail_topic(topic: str, seconds: float) -> list[dict]:
    """Read records appended to `topic` during the next `seconds` (throw-away group)."""
    from kafka import KafkaConsumer
    c = KafkaConsumer(topic, bootstrap_servers=KAFKA, group_id=f"cg-evidence-{uuid.uuid4().hex[:6]}",
                      auto_offset_reset="latest", enable_auto_commit=False, consumer_timeout_ms=1000)
    out, end = [], time.time() + seconds
    c.poll(timeout_ms=2000)   # join + position at end
    while time.time() < end:
        for recs in c.poll(timeout_ms=1000).values():
            for r in recs:
                out.append({"_kafka_ts": r.timestamp, **json.loads(r.value)})
    c.close()
    return out


def cmd_raw_sample(a):
    evs = tail_topic("cg.metrics.raw", a.seconds)
    print(f"raw events received in {a.seconds}s: {len(evs)}")
    by_src = Counter(e["source"] for e in evs)
    print("by source:", dict(sorted(by_src.items())))
    print("distinct (source, entity, metric):", len({(e['source'], e['entity'], e['metric']) for e in evs}))
    print("entities:", sorted({f"{e['source']}:{e['entity']}" for e in evs}))
    status = Counter((e["source"], e["entity"], e.get("status")) for e in evs if e["metric"] == "endpoint_up" and e.get("status") != "ok")
    print("non-ok endpoint statuses:", dict(status) or "none")
    want = [("hdfs", "namenode", "live_datanodes"), ("docker", "cg-spark-worker-1", "cpu_pct"),
            ("spark", "spark-master", "alive_workers"), ("kafka", "cg-workload-consumer/cg.workload.events", "lag"),
            ("yarn", "resourcemanager", "active_nodes"), ("docker", "cg-datanode2", "up"), ("hdfs", "namenode", "endpoint_up")]
    for s, en, m in want:
        hit = next((e for e in evs if (e["source"], e["entity"], e["metric"]) == (s, en, m)), None)
        if hit:
            hit = {k: v for k, v in hit.items() if k != "_kafka_ts"}
            print("SAMPLE", json.dumps(hit))


def cmd_features_sample(a):
    fs = tail_topic("cg.features", a.seconds)
    print(f"feature records received in {a.seconds}s: {len(fs)}; distinct windows: {len({f['window_start'] for f in fs})}")
    for want in (("hdfs", "namenode", "live_datanodes"), ("docker", "cg-spark-worker-1", "cpu_pct"),
                 ("kafka", "cg-workload-consumer/cg.workload.events", "lag")):
        hit = next((f for f in fs if (f["source"], f["entity"], f["metric"]) == want), None)
        if hit:
            print("SAMPLE", json.dumps({k: v for k, v in hit.items() if k != "_kafka_ts"}))
    if fs:
        delays = [(f["_kafka_ts"] - (f["window_start_ms"] + 30000)) / 1000 for f in fs]
        print(f"window_end -> Kafka emit delay s: min={min(delays):.1f} median={statistics.median(delays):.1f} max={max(delays):.1f}")


def cmd_mongo_summary(a):
    db = mongo_db()
    print("collections:", sorted(db.list_collection_names()))
    print("metrics (time-series) docs:", db.metrics.estimated_document_count())
    print("features docs:", db.features.estimated_document_count())
    last = db.features.find_one(sort=[("window_start", -1)])
    if last:
        last.pop("kafka", None)
        print("latest feature:", json.dumps(last, default=str))
    dup = list(db.features.aggregate([
        {"$group": {"_id": {"w": "$window_start_ms", "s": "$source", "e": "$entity", "m": "$metric"}, "n": {"$sum": 1}}},
        {"$match": {"n": {"$gt": 1}}}, {"$count": "dup_keys"}], allowDiskUse=True))
    print("duplicate natural keys (window,source,entity,metric):", dup[0]["dup_keys"] if dup else 0)
    redelivered = db.features.count_documents({"delivery_count": {"$gt": 1}})
    print("feature docs delivered more than once (merged by upsert):", redelivered)
    st = db.command("dbStats", scale=1024 * 1024)
    print(f"db storage MB: data={st['dataSize']:.1f} storage={st['storageSize']:.1f} indexes={st['indexSize']:.1f}")


def since(minutes: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(minutes=minutes)


def cmd_timeline(a):
    db = mongo_db()
    q = {"entity": a.entity, "metric": a.metric, "window_start": {"$gte": since(a.minutes)}}
    rows = list(db.features.find(q, sort=[("window_start", 1)]))
    print(f"{a.entity} {a.metric}: {len(rows)} windows")
    print(f"{'window_start':24} {'avg':>10} {'min':>10} {'max':>10} {'std':>8} {'change':>9} {'n':>3}")
    for r in rows:
        std = "null" if r.get("std") is None else f"{r['std']:.2f}"
        print(f"{r['window_start']:%Y-%m-%dT%H:%M:%SZ}     {r['avg']:10.2f} {r['min']:10.2f} {r['max']:10.2f} {std:>8} {r['change']:9.2f} {r['count']:3d}")


def cmd_raw_timeline(a):
    db = mongo_db()
    rows = list(db.metrics.find({"meta.entity": a.entity, "meta.metric": a.metric, "ts": {"$gte": since(a.minutes)}},
                                sort=[("ts", 1)]))
    print(f"raw {a.entity} {a.metric}: {len(rows)} samples")
    for r in rows:
        print(f"{r['ts']:%H:%M:%S}  {r['value']:.2f}  {r.get('status', '')}")


def cmd_latency(a):
    db = mongo_db()
    rows = list(db.features.find({"window_start": {"$gte": since(a.minutes)}, "processed_at": {"$exists": True}},
                                 {"window_end": 1, "processed_at": 1, "first_written_at": 1, "last_event_ts": 1}))
    if not rows:
        print("no rows")
        return
    pe = [(r["processed_at"] - r["window_end"]).total_seconds() for r in rows]
    we = [(r["first_written_at"] - r["window_end"]).total_seconds() for r in rows]
    q = lambda xs: f"min={min(xs):.1f} p50={statistics.median(xs):.1f} p95={sorted(xs)[int(0.95 * (len(xs) - 1))]:.1f} max={max(xs):.1f}"  # noqa: E731
    print(f"features analysed: {len(rows)}")
    print("window_end -> Spark processed_at (s):", q(pe))
    print("window_end -> first MongoDB write (s):", q(we))
    print("window_start -> first MongoDB write (s) = above + 30 s window length")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("raw-sample"); s.add_argument("--seconds", type=float, default=6); s.set_defaults(f=cmd_raw_sample)
    s = sub.add_parser("features-sample"); s.add_argument("--seconds", type=float, default=25); s.set_defaults(f=cmd_features_sample)
    s = sub.add_parser("mongo-summary"); s.set_defaults(f=cmd_mongo_summary)
    for name, fn in (("timeline", cmd_timeline), ("raw-timeline", cmd_raw_timeline)):
        s = sub.add_parser(name); s.add_argument("entity"); s.add_argument("metric")
        s.add_argument("--minutes", type=float, default=10); s.set_defaults(f=fn)
    s = sub.add_parser("latency"); s.add_argument("--minutes", type=float, default=10); s.set_defaults(f=cmd_latency)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    sys.exit(main())
