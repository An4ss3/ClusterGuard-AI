"""Bounded, reversible incident injection (host side, uses .venv and the docker CLI).

  python scripts/inject.py datanode  --duration 150 [--run-id calib-01]
  python scripts/inject.py cpu       --duration 150 [--workers 4]
  python scripts/inject.py kafka-lag --duration 150 [--mode slow|pause] [--delay-ms 200]
  python scripts/inject.py restore-all

Only the allow-listed containers below can be touched. Duration is capped at 300 s.
Restoration always runs (finally block, also on Ctrl-C). Ground truth is stored in
MongoDB collection `injections` (t_inject, t_restore, t_recovered, observations).
The injector also prints direct probe readings every 5 s (independent of the pipeline).
"""
from __future__ import annotations

import argparse
import json
import signal
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evidence import ENV, KAFKA, mongo_db  # noqa: E402

ALLOW = {"datanode": "cg-datanode2", "cpu": "cg-spark-worker-1", "kafka-lag": "cg-kafka-consumer"}
MAX_DURATION_S = 300
GROUP, TOPIC = "cg-workload-consumer", "cg.workload.events"


def now():
    return datetime.now(timezone.utc)


def sh(*args, check=True, timeout=60):
    r = subprocess.run(list(args), capture_output=True, text=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} -> {r.returncode}: {r.stderr.strip()[:200]}")
    return r.stdout.strip()


# ---------------------------------------------------------------- direct probes
def nn_state():
    url = f"http://127.0.0.1:{ENV.get('CG_PORT_HDFS_UI', '9870')}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem"
    b = json.load(urllib.request.urlopen(url, timeout=5))["beans"][0]
    return {"live": b["NumLiveDataNodes"], "dead": b["NumDeadDataNodes"], "stale": b["StaleDataNodes"],
            "under_replicated": b["UnderReplicatedBlocks"]}


def cpu_state():
    out = sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}", "cg-spark-worker-1", "cg-spark-worker-2")
    return {line.split()[0]: float(line.split()[1].rstrip("%")) for line in out.splitlines()}


_lag_clients = {}


def lag_state():
    from kafka import KafkaConsumer, TopicPartition
    if not _lag_clients:
        _lag_clients["end"] = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
        _lag_clients["grp"] = KafkaConsumer(bootstrap_servers=KAFKA, group_id=GROUP, enable_auto_commit=False)
    tps = [TopicPartition(TOPIC, p) for p in sorted(_lag_clients["end"].partitions_for_topic(TOPIC))]
    ends = _lag_clients["end"].end_offsets(tps)
    lag = sum(ends[tp] - (_lag_clients["grp"].committed(tp) or 0) for tp in tps)
    return {"lag": lag}


PROBES = {"datanode": nn_state, "cpu": cpu_state, "kafka-lag": lag_state}


# ---------------------------------------------------------------- scenarios
def inject(scenario, a):
    target = ALLOW[scenario]
    if scenario == "datanode":
        sh("docker", "stop", "-t", "10", target)
    elif scenario == "cpu":
        sh("docker", "exec", "-d", target, "bash", "-c",
           f"for i in $(seq {a.workers}); do timeout {a.duration} yes > /dev/null & done; wait")
    elif scenario == "kafka-lag":
        ctl = {"mode": a.mode, "delay_ms": a.delay_ms, "expires_at_ms": int((time.time() + a.duration) * 1000)}
        sh("docker", "exec", target, "python", "-c",
           f"import json; json.dump({ctl!r}, open('/tmp/cg_control.json', 'w'))")


def restore(scenario):
    target = ALLOW[scenario]
    if scenario == "datanode":
        sh("docker", "start", target, check=False)
    elif scenario == "cpu":
        sh("docker", "exec", target, "pkill", "-x", "yes", check=False)
    elif scenario == "kafka-lag":
        sh("docker", "exec", target, "python", "-c",
           "import json,time; json.dump({'mode':'normal','expires_at_ms':int(time.time()*1000)+5000}, open('/tmp/cg_control.json','w'))",
           check=False)


def recovered(scenario) -> bool:
    if scenario == "datanode":
        s = nn_state()
        return s["live"] == 2 and s["dead"] == 0
    if scenario == "cpu":
        return sh("docker", "exec", ALLOW["cpu"], "bash", "-c", "pgrep -c -x yes || true") in ("", "0")
    return lag_state()["lag"] < 100


def restore_all():
    for s in ALLOW:
        restore(s)
    print("restore-all done:", {s: recovered(s) for s in ALLOW})


def run(scenario, a):
    if not 10 <= a.duration <= MAX_DURATION_S:
        raise SystemExit(f"duration must be within 10..{MAX_DURATION_S} s")
    db = mongo_db()
    active = db.injections.find_one({"status": "active"})
    if active:
        raise SystemExit(f"another injection is active: {active['_id']} ({active['scenario']}); run restore-all")
    if not recovered(scenario):
        raise SystemExit(f"{scenario}: cluster not in normal state before injection; refusing")
    doc = {"_id": f"inj-{now():%Y%m%dT%H%M%SZ}-{scenario}-{uuid.uuid4().hex[:4]}", "run_id": a.run_id,
           "scenario": scenario, "target": ALLOW[scenario], "status": "active",
           "params": {"duration_s": a.duration, "workers": a.workers if scenario == "cpu" else None,
                      "mode": a.mode if scenario == "kafka-lag" else None,
                      "delay_ms": a.delay_ms if scenario == "kafka-lag" else None},
           "baseline": PROBES[scenario](), "observations": []}
    probe = PROBES[scenario]
    print(f"[{now():%H:%M:%S}] baseline {doc['baseline']}")
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    try:
        doc["t_inject"] = now()
        db.injections.insert_one(doc)
        inject(scenario, a)
        print(f"[{doc['t_inject']:%H:%M:%S}] INJECTED {scenario} on {ALLOW[scenario]} for {a.duration}s")
        end = time.time() + a.duration
        while time.time() < end:
            obs = {"t": now(), **probe()}
            doc["observations"].append(obs)
            print(f"[{obs['t']:%H:%M:%S}] {json.dumps({k: v for k, v in obs.items() if k != 't'})}")
            time.sleep(max(0.0, min(5.0, end - time.time())))
    finally:
        restore(scenario)
        t_restore = now()
        print(f"[{t_restore:%H:%M:%S}] RESTORED {scenario}")
        t_rec, deadline = None, time.time() + 180
        while time.time() < deadline:
            obs = {"t": now(), **probe(), "phase": "recovery"}
            doc["observations"].append(obs)
            print(f"[{obs['t']:%H:%M:%S}] recovery {json.dumps({k: v for k, v in obs.items() if k not in ('t', 'phase')})}")
            if recovered(scenario):
                t_rec = now()
                break
            time.sleep(5)
        db.injections.update_one({"_id": doc["_id"]}, {"$set": {
            "t_restore": t_restore, "t_recovered": t_rec, "observations": doc["observations"],
            "status": "restored" if t_rec else "restore_unconfirmed"}})
        print(f"[{now():%H:%M:%S}] recovered={'yes after %.0fs' % (t_rec - t_restore).total_seconds() if t_rec else 'NOT CONFIRMED'}"
              f" id={doc['_id']}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=[*ALLOW, "restore-all"])
    ap.add_argument("--duration", type=int, default=150)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--mode", choices=["slow", "pause"], default="slow")
    ap.add_argument("--delay-ms", type=int, default=200)
    a = ap.parse_args()
    if a.scenario == "restore-all":
        restore_all()
    else:
        run(a.scenario, a)


if __name__ == "__main__":
    main()
