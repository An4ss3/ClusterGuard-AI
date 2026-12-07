"""Dedicated Kafka workload (topic cg.workload.events, group cg-workload-consumer).

producer: python -m cg.kafka_workload producer
    Sends small JSON orders at CG_KW_RATE msg/s, modulated by a slow deterministic
    sine (+-CG_KW_RATE_SWING) and by the intensity control file.
consumer: python -m cg.kafka_workload consumer
    Processes messages (CG_KW_PROC_MS per message) and commits offsets every second.

Control file (written with `docker exec`, re-read every second, always expires):
    /tmp/cg_control.json  {"mode": "slow"|"pause"|"normal", "delay_ms": 200,
                           "intensity": 1.5, "expires_at_ms": 1796650000000}
The consumer clamps any request to CG_KW_MAX_INCIDENT_S (default 300 s) and reverts
to normal automatically when the file expires, is removed or is invalid.
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import sys
import threading
import time

from cg.common import TOPIC_WORKLOAD, env, env_float, env_int

log = logging.getLogger("kafka-workload")
CONTROL_FILE = env("CG_CONTROL_FILE", "/tmp/cg_control.json")
MAX_INCIDENT_S = env_int("CG_KW_MAX_INCIDENT_S", 300)
GROUP = env("CG_KW_GROUP", "cg-workload-consumer")


def read_control(path: str = CONTROL_FILE, now_ms: int | None = None,
                 max_incident_s: int = MAX_INCIDENT_S, started: dict | None = None) -> dict:
    """Return the active control {mode, delay_ms, intensity}. Anything invalid or
    expired means normal operation. `started` remembers when a non-normal mode began
    so that the hard cap applies even if expires_at_ms is far in the future."""
    normal = {"mode": "normal", "delay_ms": 0, "intensity": 1.0, "reason": "default"}
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    try:
        with open(path, encoding="utf-8") as f:
            c = json.load(f)
        mode = c.get("mode", "normal")
        exp = int(c["expires_at_ms"])
        if mode not in ("normal", "slow", "pause"):
            return {**normal, "reason": "invalid mode"}
        if now_ms >= exp:
            return {**normal, "reason": "expired"}
        delay = max(0, min(int(c.get("delay_ms", 0)), 5000))
        intensity = max(0.1, min(float(c.get("intensity", 1.0)), 4.0))
        if mode != "normal" and started is not None:
            key = (mode, exp)
            started.setdefault(key, now_ms)
            if now_ms - started[key] > max_incident_s * 1000:
                return {**normal, "reason": "hard cap reached"}
        return {"mode": mode, "delay_ms": delay, "intensity": intensity, "reason": "control file"}
    except FileNotFoundError:
        return normal
    except (ValueError, KeyError, TypeError, OSError):
        return {**normal, "reason": "invalid control file"}


def target_rate(t: float, base: float, swing: float, period_s: float, intensity: float) -> float:
    """Normal-traffic rate: base * (1 + swing*sin(2*pi*t/period)) * intensity."""
    return max(0.5, base * (1.0 + swing * math.sin(2 * math.pi * t / period_s)) * intensity)


def producer():
    from kafka import KafkaProducer
    base = env_float("CG_KW_RATE", 20.0)
    swing = env_float("CG_KW_RATE_SWING", 0.3)
    period = env_float("CG_KW_RATE_PERIOD_S", 900.0)
    rng = random.Random(env_int("CG_KW_SEED", 42))
    bs = env("CG_KAFKA_BOOTSTRAP", "kafka:29092")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    p = None
    seq, last_log, sent_since = 0, time.time(), 0
    log.info("producer started base=%.1f msg/s swing=%.2f period=%.0fs topic=%s", base, swing, period, TOPIC_WORKLOAD)
    while not stop.is_set():
        if p is None:
            try:
                p = KafkaProducer(bootstrap_servers=bs, acks=1, linger_ms=20,
                                  value_serializer=lambda v: json.dumps(v).encode())
            except Exception as exc:
                log.warning("kafka unavailable: %s", exc)
                stop.wait(5)
                continue
        ctl = read_control()
        r = target_rate(time.time(), base, swing, period, ctl["intensity"])
        t0 = time.time()
        n = max(1, int(round(r)))
        for _ in range(n):
            seq += 1
            msg = {"seq": seq, "ts_ms": int(time.time() * 1000), "order_id": f"o{seq:09d}",
                   "store": rng.randint(1, 50), "amount": round(rng.uniform(1, 500), 2)}
            try:
                p.send(TOPIC_WORKLOAD, value=msg)
                sent_since += 1
            except Exception as exc:
                log.warning("send failed: %s", exc)
        stop.wait(max(0.0, 1.0 - (time.time() - t0)))
        if time.time() - last_log >= 60:
            log.info("producer seq=%d rate_last_min=%.1f msg/s target=%.1f intensity=%.2f",
                     seq, sent_since / (time.time() - last_log), r, ctl["intensity"])
            last_log, sent_since = time.time(), 0
    if p:
        p.flush(5)
        p.close(5)


def consumer():
    from kafka import KafkaConsumer
    proc_ms = env_float("CG_KW_PROC_MS", 2.0)
    bs = env("CG_KAFKA_BOOTSTRAP", "kafka:29092")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    started: dict = {}
    c = None
    mode = "normal"
    processed, last_log, last_commit = 0, time.time(), time.time()
    log.info("consumer started group=%s proc_ms=%.1f max_incident_s=%d", GROUP, proc_ms, MAX_INCIDENT_S)
    while not stop.is_set():
        if c is None:
            try:
                c = KafkaConsumer(TOPIC_WORKLOAD, bootstrap_servers=bs, group_id=GROUP,
                                  enable_auto_commit=False, auto_offset_reset="latest",
                                  max_poll_records=200, session_timeout_ms=10000,
                                  max_poll_interval_ms=600000,
                                  value_deserializer=lambda b: json.loads(b.decode()))
            except Exception as exc:
                log.warning("kafka unavailable: %s", exc)
                stop.wait(5)
                continue
        ctl = read_control(started=started)
        if ctl["mode"] != mode:
            log.info("consumer mode %s -> %s (delay_ms=%d, reason=%s)", mode, ctl["mode"], ctl["delay_ms"], ctl["reason"])
            if ctl["mode"] == "pause":
                c.pause(*c.assignment())
            elif mode == "pause":
                c.resume(*c.paused())
            mode = ctl["mode"]
            if mode == "normal":
                started.clear()
                try:
                    os.remove(CONTROL_FILE)   # cleanup of an expired control file
                except OSError:
                    pass
        batch = c.poll(timeout_ms=500, max_records=200 if mode == "normal" else 5)
        if mode == "pause":
            c.pause(*c.assignment())   # partitions assigned after a rebalance stay paused
        for _tp, records in batch.items():
            for _rec in records:
                time.sleep((proc_ms + ctl["delay_ms"]) / 1000.0)
                processed += 1
        if time.time() - last_commit >= 1.0:
            try:
                c.commit()
            except Exception as exc:
                log.warning("commit failed: %s", exc)
            last_commit = time.time()
        if time.time() - last_log >= 60:
            log.info("consumer processed_last_min=%d mode=%s", processed, mode)
            processed, last_log = 0, time.time()
    if c:
        try:
            c.commit()
        finally:
            c.close()


if __name__ == "__main__":
    logging.basicConfig(level=env("CG_LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.ERROR)
    {"producer": producer, "consumer": consumer}[sys.argv[1]]()
