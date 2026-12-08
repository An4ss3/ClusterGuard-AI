"""Episode detection under two definitions (reads frozen artifacts; does not change any model,
threshold, label or the existing results/eval/<run>/metrics.json).

  python scripts/episode_onset.py --run-id test-01

coverage    : (definition used in metrics.json) a signal of the expected subsystem exists in
              [t_inject, t_restore + 60 s]; delay = first such signal - t_inject.
post-onset  : the signal must be based on data measured after the injection, and the method must not
              already have been alerting on pre-onset data. Evidence time = window end (window
              signals) or event timestamp (fast rules). A method that signalled with evidence in
              [t_inject - 60 s, t_inject] is not credited for that episode (ongoing alert, not a
              detection); otherwise its first signal with evidence > t_inject counts, delay measured
              at availability time. Combined = earliest post-onset signal of any method.
The replay is deterministic; the script checks that it reproduces metrics.json before writing.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "scripts"))

import evaluate as ev  # noqa: E402
from cg.detection import DetectorCore  # noqa: E402

METHODS = {"rules_fast": lambda s: s["method"] == "rule" and s["rule"].endswith("-fast"),
           "rules_window": lambda s: s["method"] == "rule" and not s["rule"].endswith("-fast"),
           "ml": lambda s: s["method"] == "ml"}
LOOKBACK = timedelta(seconds=60)


def main():
    import joblib
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="test-01")
    a = ap.parse_args()
    manifest = json.loads((ev.MODEL_DIR / "manifest.json").read_text(encoding="utf-8"))
    frozen = json.loads((ROOT / "results" / "eval" / a.run_id / "metrics.json").read_text(encoding="utf-8"))
    assert manifest["artifact"]["sha256"] == frozen["artifact_sha256"], "model artifact differs from the evaluated one"
    injections = json.loads((ROOT / "results" / "runs" / f"{a.run_id}.injections.json").read_text(encoding="utf-8"))
    for i in injections:
        for k in ("t_inject", "t_restore", "t_recovered"):
            i[k] = ev.dt(i[k]) if i.get(k) else None
    windows, avail, raw = ev.load(a.run_id)
    core = DetectorCore(joblib.load(ev.MODEL_DIR / "models.joblib"), manifest["model_version"], manifest["rules"]["params"])
    stream = sorted([("w", avail[k], k) for k in windows] + [("r", e["_ts"], e) for e in raw],
                    key=lambda x: (x[1], 0 if x[0] == "r" else 1))
    for kind, t, obj in stream:
        n = len(core.signal_log)
        if kind == "w":
            core.process_window(obj, windows[obj], t)
            evidence = obj + timedelta(seconds=30)          # window end
        else:
            core.process_fast(obj, t, obj["_ts"])
            evidence = obj["_ts"]
        for s in core.signal_log[n:]:
            s["evidence"] = evidence
    sigs = core.signal_log
    out, check = [], []
    for inj in sorted(injections, key=lambda d: d["t_inject"]):
        t0, t1 = inj["t_inject"], inj["t_restore"] + timedelta(seconds=ev.TRANSITION_S)
        sub = ev.EXPECTED_SUB[inj["scenario"]]
        e = {"scenario": inj["scenario"], "t_inject": t0.isoformat(), "duration_s": round((inj["t_restore"] - t0).total_seconds())}
        post = []
        for m, sel in METHODS.items():
            mine = [s for s in sigs if sel(s) and s["subsystem"] == sub]
            during = [s for s in mine if t0 <= s["at"] <= t1]
            before = [s for s in mine if t0 - LOOKBACK <= s["evidence"] <= t0]
            after = [s for s in mine if s["evidence"] > t0 and t0 <= s["at"] <= t1]
            cov = (during[0]["at"] - t0).total_seconds() if during else None
            po = None if before or not after else (after[0]["at"] - t0).total_seconds()
            e[m] = {"coverage_delay_s": cov, "post_onset_delay_s": po, "active_before_onset": bool(before)}
            if po is not None:
                post.append(po)
        covs = [e[m]["coverage_delay_s"] for m in METHODS if e[m]["coverage_delay_s"] is not None]
        e["combined"] = {"coverage_delay_s": min(covs) if covs else None, "post_onset_delay_s": min(post) if post else None}
        e["rules"] = {"coverage_delay_s": min([x for x in (e["rules_fast"]["coverage_delay_s"], e["rules_window"]["coverage_delay_s"]) if x is not None], default=None),
                      "post_onset_delay_s": min([x for x in (e["rules_fast"]["post_onset_delay_s"], e["rules_window"]["post_onset_delay_s"]) if x is not None], default=None)}
        out.append(e)
        f = next(x for x in frozen["episodes"] if x["t_inject"] == inj["t_inject"].isoformat())
        check.append(all(f[m]["delay_s"] == e[m]["coverage_delay_s"] for m in ("rules_fast", "rules_window", "ml", "combined")))
    assert all(check), "replay does not reproduce the frozen metrics.json episode delays"
    summary = {}
    for m in ("rules", "ml", "combined"):
        cov = [e[m]["coverage_delay_s"] for e in out]
        po = [e[m]["post_onset_delay_s"] for e in out]
        summary[m] = {"episodes": len(out), "covered": sum(x is not None for x in cov), "post_onset_detected": sum(x is not None for x in po)}
    res = {"run_id": a.run_id, "lookback_s": LOOKBACK.total_seconds(), "reproduces_metrics_json": True,
           "definitions": __doc__.split("\n\n")[1].strip(), "summary": summary, "episodes": out}
    path = ROOT / "results" / "eval" / a.run_id / "episodes_onset.json"
    path.write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(json.dumps(summary))
    for e in out:
        print(f"{e['scenario']:9} {e['t_inject'][11:19]} " + " | ".join(
            f"{m}: cov {e[m]['coverage_delay_s']} / post {e[m]['post_onset_delay_s']}" for m in ("rules", "ml", "combined")))


if __name__ == "__main__":
    main()
