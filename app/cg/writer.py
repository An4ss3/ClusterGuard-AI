"""Kafka -> MongoDB writer.

Consumes cg.features (aggregated windows) and cg.metrics.raw (raw measurements) with
consumer group cg-mongo-writer, auto-commit disabled:
  1. poll a batch,
  2. persist it (features: idempotent upsert on _id = feature_id;
     raw: insert into a bounded time-series collection),
  3. commit the Kafka offsets only after step 2 succeeded.
On a MongoDB failure the same batch is retried with exponential backoff and nothing is
committed, so a crash or restart re-delivers it; the upsert makes re-delivery harmless.
"""
from __future__ import annotations

import json
import logging
import signal
import threading
import time
from datetime import datetime, timezone

from cg.common import (TOPIC_FEATURES, TOPIC_RAW, env, env_int, feature_id, parse_iso,
                       validate_feature, validate_raw)

log = logging.getLogger("writer")


def feature_to_doc(f: dict, partition: int, offset: int, now: datetime) -> tuple[str, dict]:
    """Return (_id, $set document) for one cg.feature.v1 record."""
    fid = feature_id(f["window_start_ms"], f["source"], f["entity"], f["metric"])
    doc = {k: f.get(k) for k in ("window_id", "source", "entity", "metric", "unit", "avg", "min", "max",
                                 "std", "first", "last", "change", "count", "expected_count",
                                 "completeness", "window_start_ms")}
    doc["window_start"] = parse_iso(f["window_start"])
    doc["window_end"] = parse_iso(f["window_end"])
    if f.get("last_event_ts"):
        doc["last_event_ts"] = parse_iso(f["last_event_ts"])
    if f.get("processed_at"):
        doc["processed_at"] = parse_iso(f["processed_at"])
    doc["written_at"] = now
    doc["kafka"] = {"partition": partition, "offset": offset}
    doc["quality"] = {
        "complete": f.get("expected_count") is not None and f.get("count", 0) >= f["expected_count"],
        "std_defined": f.get("std") is not None,
    }
    return fid, doc


def raw_to_doc(ev: dict) -> dict:
    """Time-series document: metaField `meta` = series identity, timeField `ts`."""
    d = {"ts": datetime.fromtimestamp(ev["ts_ms"] / 1000.0, tz=timezone.utc),
         "meta": {"source": ev["source"], "entity": ev["entity"], "metric": ev["metric"], "unit": ev["unit"]},
         "value": float(ev["value"])}
    if ev.get("status") is not None:
        d["status"] = ev["status"]
    if ev.get("seq") is not None:
        d["seq"] = ev["seq"]
    return d


def ensure_schema(db, raw_ttl_s: int, feature_ttl_s: int):
    """Idempotent. Phase 0 created `metrics` as a plain collection; if it is still empty
    it is replaced by a time-series collection (compact, bounded by TTL)."""
    names = db.list_collection_names()
    if "metrics" in names:
        opts = db["metrics"].options()
        if "timeseries" not in opts:
            if db["metrics"].estimated_document_count() == 0:
                db["metrics"].drop()
                names.remove("metrics")
                log.info("replaced empty plain 'metrics' collection by a time-series collection")
            else:
                raise RuntimeError("'metrics' is a non-empty plain collection; refusing to migrate")
    if "metrics" not in names:
        db.create_collection("metrics", timeseries={"timeField": "ts", "metaField": "meta",
                                                    "granularity": "seconds"},
                             expireAfterSeconds=raw_ttl_s)
    elif db["metrics"].options().get("expireAfterSeconds") != raw_ttl_s:
        try:   # needs collMod privilege (dbAdmin); readWrite alone keeps the existing TTL
            db.command("collMod", "metrics", expireAfterSeconds=raw_ttl_s)
        except Exception as exc:
            log.warning("could not change raw TTL (%s); keeping existing value", exc)
    db["metrics"].create_index([("meta.entity", 1), ("meta.metric", 1), ("ts", -1)])
    f = db["features"]
    f.create_index([("window_start", 1)], expireAfterSeconds=feature_ttl_s, name="ttl_window_start")
    f.create_index([("entity", 1), ("metric", 1), ("window_start", -1)])
    f.create_index([("source", 1), ("window_start", -1)])
    db["injections"].create_index([("t_inject", -1)])
    db["injections"].create_index([("status", 1)])


class Writer:
    def __init__(self):
        from pymongo import MongoClient
        self.mongo = MongoClient(env("CG_MONGO_URI", ""), serverSelectionTimeoutMS=5000,
                                 tz_aware=True, appname="cg-writer")
        self.db = self.mongo[env("CG_MONGO_DB", "clusterguard")]
        self.raw_ttl = env_int("CG_RAW_TTL_S", 172800)
        self.feature_ttl = env_int("CG_FEATURE_TTL_S", 1209600)
        self.stop = threading.Event()
        self.stats = {"features_upserted": 0, "features_matched_existing": 0, "raw_inserted": 0,
                      "invalid": 0, "retries": 0, "commits": 0}

    def persist(self, records) -> None:
        from pymongo import UpdateOne
        now = datetime.now(timezone.utc)
        ops, raws = [], []
        for rec in records:
            try:
                v = json.loads(rec.value)
            except ValueError:
                self.stats["invalid"] += 1
                continue
            if rec.topic == TOPIC_FEATURES:
                problems = validate_feature(v)
                if problems:
                    self.stats["invalid"] += 1
                    log.warning("invalid feature %s: %s", rec.offset, problems)
                    continue
                fid, doc = feature_to_doc(v, rec.partition, rec.offset, now)
                ops.append(UpdateOne({"_id": fid},
                                     {"$set": doc, "$setOnInsert": {"first_written_at": now},
                                      "$inc": {"delivery_count": 1}}, upsert=True))
            elif rec.topic == TOPIC_RAW:
                if validate_raw(v):
                    self.stats["invalid"] += 1
                    continue
                raws.append(raw_to_doc(v))
        if ops:
            r = self.db["features"].bulk_write(ops, ordered=False)
            self.stats["features_upserted"] += r.upserted_count
            self.stats["features_matched_existing"] += r.matched_count
        if raws:
            self.db["metrics"].insert_many(raws, ordered=False)
            self.stats["raw_inserted"] += len(raws)

    def run(self):
        from kafka import KafkaConsumer
        from pymongo.errors import PyMongoError
        backoff_max = 30
        while not self.stop.is_set():
            try:
                ensure_schema(self.db, self.raw_ttl, self.feature_ttl)
                break
            except PyMongoError as exc:
                log.warning("mongodb not ready: %s", exc)
                self.stop.wait(5)
        consumer = KafkaConsumer(
            TOPIC_FEATURES, TOPIC_RAW, bootstrap_servers=env("CG_KAFKA_BOOTSTRAP", "kafka:29092"),
            group_id=env("CG_WRITER_GROUP", "cg-mongo-writer"), enable_auto_commit=False,
            auto_offset_reset="earliest", max_poll_records=2000, max_poll_interval_ms=900000)
        log.info("writer started raw_ttl=%ss feature_ttl=%ss", self.raw_ttl, self.feature_ttl)
        last_log = time.time()
        while not self.stop.is_set():
            batch = consumer.poll(timeout_ms=1000)
            records = [r for rs in batch.values() for r in rs]
            if not records:
                continue
            delay = 1
            while not self.stop.is_set():
                try:
                    self.persist(records)
                    break
                except PyMongoError as exc:
                    self.stats["retries"] += 1
                    log.error("mongodb write failed (%s), retry in %ss, offsets NOT committed",
                              type(exc).__name__, delay)
                    self.stop.wait(delay)
                    delay = min(backoff_max, delay * 2)
            else:
                break   # stopping before a successful write: do not commit
            consumer.commit()
            self.stats["commits"] += 1
            if time.time() - last_log >= 60:
                log.info("writer stats %s", self.stats)
                last_log = time.time()
        consumer.close(autocommit=False)
        log.info("writer stopped %s", self.stats)


def main():
    logging.basicConfig(level=env("CG_LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.ERROR)
    w = Writer()
    signal.signal(signal.SIGTERM, lambda *_: w.stop.set())
    w.run()


if __name__ == "__main__":
    main()
