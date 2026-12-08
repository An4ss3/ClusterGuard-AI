"""Independent labelled evaluation run (e.g. test-01): normal traffic + 2 fresh injections per scenario.

  python scripts/run_test.py --run-id test-01 [--seed 2027] [--reps 2]

- Refuses to start unless the model manifest is frozen (thresholds fixed on calibration data);
  the manifest and artifact hashes are stored with the experiment.
- Schedule (seeded): 6 min normal, then the injections in shuffled order, each followed by
  4 min of normal traffic. Durations are drawn from {120, 150, 180} s. Kafka lag alternates
  between 'slow' (200 ms/msg) and 'pause'.
- Ground truth = actual t_inject / t_restore / t_recovered written by inject.py (collection `injections`,
  run_id = test-01). The detector output is never used to label anything.
- Keeps the host awake and marks the run invalid if the host is suspended.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evidence import ROOT, mongo_db  # noqa: E402
from inject import run as run_injection  # noqa: E402
from keepawake import SuspendDetector, keep_awake, release  # noqa: E402
from record_normal import export, guard, log, now  # noqa: E402

MANIFEST = ROOT / "models" / "if-v1" / "manifest.json"


def sleep_watch(seconds: float, susp: SuspendDetector, violations: list):
    end = time.time() + seconds
    while time.time() < end:
        time.sleep(min(5, max(0.0, end - time.time())))
        gap = susp.tick()
        if gap:
            violations.append({"t": now().isoformat(), "violation": f"host suspended or loop frozen for {gap:.0f} s",
                               "gap_start": (now() - timedelta(seconds=gap)).isoformat()})
            log(f"GUARD VIOLATION host suspended for {gap:.0f} s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--seed", type=int, default=2027)
    ap.add_argument("--reps", type=int, default=2)
    ap.add_argument("--initial-normal-s", type=int, default=360)
    ap.add_argument("--gap-s", type=int, default=240)
    a = ap.parse_args()
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if not manifest.get("frozen"):
        raise SystemExit("model manifest is not frozen; calibrate first")
    db = mongo_db()
    if db.experiments.find_one({"run_id": a.run_id}):
        raise SystemExit(f"run_id {a.run_id} exists")
    v = guard()
    if v:
        raise SystemExit(f"pre-flight failed: {v}")
    rng = random.Random(a.seed)
    plan = []
    for rep in range(a.reps):
        for sc in ("datanode", "cpu", "kafka-lag"):
            plan.append({"scenario": sc, "rep": rep + 1, "duration": rng.choice([120, 150, 180]),
                         "mode": ("slow" if rep % 2 == 0 else "pause") if sc == "kafka-lag" else None})
    rng.shuffle(plan)
    start = now()
    db.experiments.insert_one({"run_id": a.run_id, "split": "test", "type": "labelled-incidents", "status": "recording",
                               "run_start": start, "seed": a.seed, "plan": plan,
                               "model_manifest": {"version": manifest["model_version"], "frozen_at": manifest["frozen_at"],
                                                  "artifact_sha256": manifest["artifact"]["sha256"],
                                                  "thresholds": manifest["thresholds"]}})
    log(f"RUN {a.run_id} start={start.isoformat()} plan={json.dumps(plan)}")
    log(f"keep-awake request: {keep_awake()}")
    susp, violations, done = SuspendDetector(20), [], []
    status = "recorded"
    try:
        log(f"initial normal period {a.initial_normal_s} s")
        sleep_watch(a.initial_normal_s, susp, violations)
        for i, p in enumerate(plan, 1):
            log(f"injection {i}/{len(plan)}: {p}")
            args = SimpleNamespace(duration=p["duration"], run_id=a.run_id, workers=4, mode=p["mode"] or "slow", delay_ms=200)
            run_injection(p["scenario"], args)
            susp.tick()
            done.append(p)
            log(f"normal period {a.gap_s} s")
            sleep_watch(a.gap_s, susp, violations)
    except KeyboardInterrupt:
        status = "aborted"
    except SystemExit as exc:
        status = "aborted"
        log(f"aborted: {exc}")
    finally:
        release()
    end = now()
    if violations:
        status = "invalid"
    log("waiting 60 s for the last windows")
    time.sleep(60)
    summary = export(db, a.run_id, start, end, violations, ROOT / "data" / "experiments" / a.run_id)
    if not summary["complete_run"]:
        status = "invalid"
    db.experiments.update_one({"run_id": a.run_id}, {"$set": {"status": status, "run_end": end, "guard_violations": violations,
                                                              "injections_done": len(done), "summary": summary}})
    log(f"DONE status={status} injections={len(done)}/{len(plan)} windows={summary['windows']} "
        f"expected={summary['windows_expected_from_duration']} gaps={len(summary['window_gaps'])}")


if __name__ == "__main__":
    main()
