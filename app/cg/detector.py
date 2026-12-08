"""Live detector service: cg.features + cg.metrics.raw -> MongoDB `detections` and `incidents`.

Two consumers in one process:
  window loop : group cg-detector on cg.features. Rows of one window arrive in one Spark batch; a
                window is processed when a newer window appears or 15 s after its last row.
                Window scoring docs are upserted by _id = window_start (idempotent); offsets are
                committed only after MongoDB writes succeeded. A window already present in
                `detections` (re-delivery after restart) is not processed a second time.
  fast loop   : group cg-detector-fast on cg.metrics.raw, starting at the latest offset; availability
                rules on each raw event, without waiting for window completion.
Incident state is shared (lock) and persisted on every change (upsert by _id = "<subsystem>|<start_ms>");
open incidents are reloaded at start, so a restart does not create duplicates.
"""
from __future__ import annotations

import json
import logging
import signal
import threading
import time
from datetime import datetime, timezone

from cg.common import TOPIC_FEATURES, TOPIC_RAW, env, parse_iso, validate_feature
from cg.detection import DetectorCore
from cg.mlfeatures import index_rows

log = logging.getLogger("detector")


def now():
    return datetime.now(timezone.utc)


class Detector:
    def __init__(self):
        import joblib
        from pymongo import MongoClient
        mdir = env("CG_MODEL_DIR", "/models/if-v1")
        self.manifest = json.load(open(f"{mdir}/manifest.json", encoding="utf-8"))
        if not self.manifest.get("frozen"):
            raise SystemExit("model manifest is not frozen")
        models = joblib.load(f"{mdir}/models.joblib")
        self.core = DetectorCore(models, self.manifest["model_version"], self.manifest["rules"]["params"])
        self.db = MongoClient(env("CG_MONGO_URI", ""), tz_aware=True, serverSelectionTimeoutMS=5000,
                              appname="cg-detector")[env("CG_MONGO_DB", "clusterguard")]
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.bs = env("CG_KAFKA_BOOTSTRAP", "kafka:29092")
        self.stats = {"windows": 0, "windows_skipped_redelivery": 0, "fast_events": 0, "incident_writes": 0}

    def setup(self):
        self.db.detections.create_index([("window_start", -1)])
        self.db.detections.create_index([("window_start", 1)], expireAfterSeconds=14 * 86400, name="ttl_window_start")
        self.db.incidents.create_index([("subsystem", 1), ("status", 1)])
        open_incs = list(self.db.incidents.find({"status": "open", "model_version": self.core.model_version}))
        self.core.restore_open(open_incs)
        log.info("model %s (sha %s) thresholds %s; reloaded %d open incidents", self.core.model_version,
                 self.manifest["artifact"]["sha256"][:12], self.manifest["thresholds"], len(open_incs))

    def persist_incidents(self, events):
        for kind, inc in events:
            doc = dict(inc)
            doc["model_version"] = self.core.model_version
            doc["updated_at"] = now()
            self.db.incidents.replace_one({"_id": doc["_id"]}, doc, upsert=True)
            self.stats["incident_writes"] += 1
            if kind in ("open", "resolve"):
                log.info("INCIDENT %s %s %s method=%s severity=%s cause=%s", kind.upper(), inc["_id"], inc["subsystem"],
                         inc["method"], inc["severity"], inc["probable_cause"][:120])

    # ------------------------------------------------------------ window loop
    def window_loop(self):
        from kafka import KafkaConsumer
        c = KafkaConsumer(TOPIC_FEATURES, bootstrap_servers=self.bs, group_id="cg-detector", enable_auto_commit=False,
                          auto_offset_reset="latest", max_poll_records=2000)
        pending: dict = {}
        last_row_at: dict = {}
        while not self.stop.is_set():
            for recs in c.poll(timeout_ms=1000).values():
                for r in recs:
                    try:
                        f = json.loads(r.value)
                    except ValueError:
                        continue
                    if validate_feature(f) or f["source"] == "test":
                        continue
                    ws = parse_iso(f["window_start"])
                    pending.setdefault(ws, []).append(f)
                    last_row_at[ws] = time.time()
            if not pending:
                continue
            newest = max(pending)
            ready = [w for w in sorted(pending) if w < newest or time.time() - last_row_at[w] > 15]
            if not ready:
                continue
            for ws in ready:
                rows = pending.pop(ws)
                last_row_at.pop(ws, None)
                self.handle_window(ws, rows)
            c.commit()
        c.close(autocommit=False)

    def handle_window(self, ws, rows):
        wid = ws.isoformat()
        if self.db.detections.find_one({"_id": wid}, {"_id": 1}):
            self.stats["windows_skipped_redelivery"] += 1
            return
        available = now()
        with self.lock:
            doc, events = self.core.process_window(ws, index_rows(rows), available)
        doc["processed_at"] = now()
        doc["feature_rows"] = len(rows)
        doc["observed"] = {f"{r['entity']}/{r['metric']}": {"avg": r["avg"], "max": r["max"], "unit": r["unit"]}
                           for r in rows if r["metric"] in ("cpu_limit_pct", "lag", "live_datanodes", "under_replicated_blocks",
                                                            "alive_workers", "nn_last_contact_s")}
        while not self.stop.is_set():
            try:
                self.db.detections.replace_one({"_id": wid}, doc, upsert=True)
                with self.lock:
                    self.persist_incidents(events)
                break
            except Exception as exc:   # MongoDB unavailable: retry, do not commit
                log.error("mongodb write failed (%s), retrying", type(exc).__name__)
                self.stop.wait(2)
        self.stats["windows"] += 1
        if self.stats["windows"] % 30 == 1:
            log.info("window %s scores %s rules=%s stats=%s", wid,
                     {s: (None if v["score"] is None else round(v["score"], 3)) for s, v in doc["ml"].items()},
                     [h["rule"] for h in doc["rules"]], self.stats)

    # ------------------------------------------------------------ fast loop
    def fast_loop(self):
        from kafka import KafkaConsumer
        c = KafkaConsumer(TOPIC_RAW, bootstrap_servers=self.bs, group_id="cg-detector-fast", enable_auto_commit=True,
                          auto_offset_reset="latest", max_poll_records=2000)
        while not self.stop.is_set():
            for recs in c.poll(timeout_ms=500).values():
                for r in recs:
                    try:
                        ev = json.loads(r.value)
                    except ValueError:
                        continue
                    if ev.get("metric") not in ("up", "live_datanodes", "alive_workers", "endpoint_up"):
                        continue
                    self.stats["fast_events"] += 1
                    ev_ts = datetime.fromtimestamp(ev["ts_ms"] / 1000, tz=timezone.utc)
                    with self.lock:
                        events = self.core.process_fast(ev, now(), ev_ts)
                        if events:
                            try:
                                self.persist_incidents(events)
                            except Exception as exc:
                                log.error("fast incident write failed: %s", exc)
        c.close()

    def run(self):
        self.setup()
        t = threading.Thread(target=self.fast_loop, name="fast", daemon=True)
        t.start()
        self.window_loop()
        t.join(5)
        log.info("detector stopped %s", self.stats)


def main():
    logging.basicConfig(level=env("CG_LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.ERROR)
    d = Detector()
    signal.signal(signal.SIGTERM, lambda *_: d.stop.set())
    d.run()


if __name__ == "__main__":
    main()
