"""Watermark experiment: send probe events for entity test/watermark-probe-<id>.

on-time : ts = now               -> must appear as a feature after window end + ~15-30 s
late    : ts = now - 120 s       -> older than the watermark (max_event_time - 15 s): dropped,
                                    counted in numRowsDroppedByWatermark, no feature
future  : ts = now + 1 day       -> invalid (would otherwise advance the watermark), counted
                                    as pipeline/cg-streaming/invalid_events
Probe source is "test" so it can be excluded from every experiment dataset.
"""
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evidence import KAFKA, mongo_db  # noqa: E402
from kafka import KafkaProducer  # noqa: E402

pid = uuid.uuid4().hex[:6]
p = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode())
t_send = int(time.time() * 1000)
for kind, offset_ms in (("ontime", 0), ("late", -120_000), ("future", 86_400_000)):
    ts = t_send + offset_ms
    ev = {"schema": "cg.metric.v1", "ts": "", "ts_ms": ts, "source": "test",
          "entity": f"watermark-probe-{pid}-{kind}", "metric": "probe", "value": 1.0, "unit": "count"}
    p.send("cg.metrics.raw", ev).get(timeout=10)
p.flush()
print(f"sent probes id={pid} at {time.strftime('%H:%M:%S', time.gmtime(t_send / 1000))}Z")
db = mongo_db()
deadline = time.time() + 90
first_seen = None
while time.time() < deadline:
    docs = list(db.features.find({"source": "test", "entity": {"$regex": f"^watermark-probe-{pid}"}}))
    ent = {d["entity"].rsplit("-", 1)[1] for d in docs}
    if "ontime" in ent and first_seen is None:
        first_seen = time.time()
        w = min(docs, key=lambda d: d["window_start"])
        print(f"on-time probe first feature after {first_seen - t_send / 1000:.1f}s "
              f"(window {w['window_start']:%H:%M:%S}-{w['window_end']:%H:%M:%S}, "
              f"first write {(w['first_written_at'] - w['window_end']).total_seconds():.1f}s after window end)")
    if first_seen and time.time() - first_seen > 40:
        break
    time.sleep(2)
docs = list(db.features.find({"source": "test", "entity": {"$regex": f"^watermark-probe-{pid}"}}))
print("windows containing on-time probe:", sum(d["entity"].endswith("ontime") for d in docs), "(expected 3: 30 s / 10 s slide)")
print("features for late probe:", sum(d["entity"].endswith("late") for d in docs), "(expected 0: dropped by watermark)")
print("features for future probe:", sum(d["entity"].endswith("future") for d in docs), "(expected 0: invalid)")
