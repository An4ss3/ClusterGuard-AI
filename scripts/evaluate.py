"""Offline evaluation of rules, Isolation Forest and their combination on a recorded run.

  python scripts/evaluate.py --run-id test-01         # labelled run (ground truth from `injections`)
  python scripts/evaluate.py --run-id calib-03        # normal-only run: false-alarm check

The recorded windows and raw availability events are replayed in time order through the same
DetectorCore as the live service, with the frozen model. Ground truth comes only from the
injector timestamps.

Window labels: anomalous if the 30 s window overlaps [t_inject, t_restore]; transition (excluded)
if it overlaps (t_restore, max(t_restore + 60 s, t_recovered)]; normal otherwise.
Alert availability time: window -> time its features were first written to MongoDB (+ detector
processing, negligible offline); raw event -> collector timestamp (lower bound, the live delay is
measured separately).
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "scripts"))

from cg.detection import DetectorCore  # noqa: E402
from cg.mlfeatures import SUBSYSTEMS  # noqa: E402
from cg.mlmodel import group_windows  # noqa: E402

EXP = ROOT / "data" / "experiments"
MODEL_DIR = ROOT / "models" / "if-v1"
EXPECTED_SUB = {"datanode": "hdfs", "cpu": "compute", "kafka-lag": "kafka"}
FAST_METRICS = {"up", "live_datanodes", "alive_workers", "endpoint_up"}
TRANSITION_S = 60


def dt(s):
    return s if isinstance(s, datetime) else datetime.fromisoformat(str(s))


def load(run_id):
    rows = [json.loads(line) for line in gzip.open(EXP / run_id / "features.jsonl.gz", "rt", encoding="utf-8")]
    rows = [r for r in rows if r["source"] != "test"]
    for r in rows:
        r["window_start"] = dt(r["window_start"])
        r["first_written_at"] = dt(r["first_written_at"])
    windows = group_windows(rows)
    avail = defaultdict(lambda: None)
    for r in rows:
        if avail[r["window_start"]] is None or r["first_written_at"] > avail[r["window_start"]]:
            avail[r["window_start"]] = r["first_written_at"]
    raw = []
    for line in gzip.open(EXP / run_id / "raw.jsonl.gz", "rt", encoding="utf-8"):
        r = json.loads(line)
        if r["meta"]["metric"] in FAST_METRICS and r["meta"]["source"] != "test":
            raw.append({"source": r["meta"]["source"], "entity": r["meta"]["entity"], "metric": r["meta"]["metric"],
                        "value": r["value"], "status": r.get("status"), "_ts": dt(r["ts"])})
    return windows, avail, raw


def label_windows(keys, injections):
    labels = {}
    for w in keys:
        we = w + timedelta(seconds=30)
        lab, sc = "normal", None
        for inj in injections:
            if w < inj["t_restore"] and we > inj["t_inject"]:
                lab, sc = "anomalous", inj["scenario"]
                break
            t_end = max(inj["t_restore"] + timedelta(seconds=TRANSITION_S), inj.get("t_recovered") or inj["t_restore"])
            if w < t_end and we > inj["t_restore"]:
                lab, sc = "transition", inj["scenario"]
        labels[w] = (lab, sc)
    return labels


def prf(tp, fp, fn, tn):
    p = tp / (tp + fp) if tp + fp else None
    r = tp / (tp + fn) if tp + fn else None
    f = 2 * p * r / (p + r) if p and r else (0.0 if p is not None and r is not None else None)
    fpr = fp / (fp + tn) if fp + tn else None
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": p, "recall": r, "f1": f, "fpr": fpr}


def main():
    import joblib
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    a = ap.parse_args()
    manifest = json.loads((MODEL_DIR / "manifest.json").read_text(encoding="utf-8"))
    assert manifest.get("frozen"), "model not frozen"
    models = joblib.load(MODEL_DIR / "models.joblib")
    out_dir = ROOT / "results" / "eval" / a.run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    from evidence import mongo_db
    db = mongo_db()
    exp = db.experiments.find_one({"run_id": a.run_id}, {"summary": 1, "status": 1, "split": 1, "run_start": 1, "run_end": 1})
    injections = sorted(db.injections.find({"run_id": a.run_id, "status": "restored"}, {"observations": 0}), key=lambda d: d["t_inject"])
    windows, avail, raw = load(a.run_id)
    keys = sorted(windows)

    core = DetectorCore(models, manifest["model_version"], manifest["rules"]["params"])
    stream = [("w", avail[k], k) for k in keys] + [("r", e["_ts"], e) for e in raw]
    stream.sort(key=lambda x: (x[1], 0 if x[0] == "r" else 1))
    docs = {}
    for kind, t, obj in stream:
        if kind == "w":
            doc, _ = core.process_window(obj, windows[obj], t)
            docs[obj] = doc
        else:
            core.process_fast(obj, t, obj["_ts"])
    incidents = core.closed + list(core.incidents.values())

    labels = label_windows(keys, injections)
    # ---------------- window level
    detectors = {"rules": lambda d: d["rule_anomaly"], "ml": lambda d: d["ml_anomaly"],
                 "combined": lambda d: d["rule_anomaly"] or d["ml_anomaly"], "ml_alert(2 consecutive)": lambda d: bool(d["ml_alert"])}
    window_metrics = {}
    for name, pred in detectors.items():
        c = defaultdict(int)
        per_sc = defaultdict(lambda: defaultdict(int))
        for k in keys:
            lab, sc = labels[k]
            if lab == "transition":
                continue
            y, p = lab == "anomalous", bool(pred(docs[k]))
            c[("tp" if p else "fn") if y else ("fp" if p else "tn")] += 1
            if y:
                per_sc[sc]["tp" if p else "fn"] += 1
        m = prf(c["tp"], c["fp"], c["fn"], c["tn"])
        m["recall_by_scenario"] = {sc: v["tp"] / (v["tp"] + v["fn"]) for sc, v in sorted(per_sc.items())}
        m["anomalous_windows_by_scenario"] = {sc: v["tp"] + v["fn"] for sc, v in sorted(per_sc.items())}
        window_metrics[name] = m
    # per-subsystem ML (window level, against the scenario that subsystem is meant to see)
    ml_by_sub = {}
    for sub in SUBSYSTEMS:
        c = defaultdict(int)
        for k in keys:
            lab, sc = labels[k]
            if lab == "transition" or (lab == "anomalous" and EXPECTED_SUB[sc] != sub):
                continue
            y, p = lab == "anomalous", bool(docs[k]["ml"][sub]["anomaly"])
            c[("tp" if p else "fn") if y else ("fp" if p else "tn")] += 1
        ml_by_sub[sub] = prf(c["tp"], c["fp"], c["fn"], c["tn"])

    # ---------------- episode level
    sigs = core.signal_log
    episodes = []
    for inj in injections:
        t0, t1 = inj["t_inject"], inj["t_restore"] + timedelta(seconds=TRANSITION_S)
        e = {"id": inj["_id"], "scenario": inj["scenario"], "t_inject": inj["t_inject"].isoformat(),
             "t_restore": inj["t_restore"].isoformat(), "duration_s": (inj["t_restore"] - inj["t_inject"]).total_seconds(),
             "params": inj["params"]}
        for method, sel in (("rules_fast", lambda s: s["method"] == "rule" and s["rule"].endswith("-fast")),
                            ("rules_window", lambda s: s["method"] == "rule" and not s["rule"].endswith("-fast")),
                            ("rules", lambda s: s["method"] == "rule"), ("ml", lambda s: s["method"] == "ml"),
                            ("combined", lambda s: True)):
            hits = [s for s in sigs if t0 <= s["at"] <= t1 and sel(s)]
            right = [s for s in hits if s["subsystem"] == EXPECTED_SUB[inj["scenario"]]]
            e[method] = {"detected": bool(hits), "detected_expected_subsystem": bool(right),
                         "delay_s": (right[0]["at"] - t0).total_seconds() if right else None,
                         "first_rule": right[0]["rule"] if right else None}
        rec = [i for i in incidents if i["subsystem"] == EXPECTED_SUB[inj["scenario"]] and i["start"] <= inj["t_restore"]
               and (i["resolved_at"] is None or i["resolved_at"] >= t0)]
        e["incident_resolved_after_restore_s"] = ((rec[-1]["resolved_at"] - inj["t_restore"]).total_seconds()
                                                  if rec and rec[-1]["resolved_at"] else None)
        e["recovered_probe_after_restore_s"] = ((inj["t_recovered"] - inj["t_restore"]).total_seconds() if inj.get("t_recovered") else None)
        episodes.append(e)

    # ---------------- false alarms in normal time
    def in_incident(t):
        return any(i["t_inject"] <= t <= max(i["t_restore"] + timedelta(seconds=TRANSITION_S), i.get("t_recovered") or i["t_restore"])
                   for i in injections)
    normal_windows = [k for k in keys if labels[k][0] == "normal"]
    normal_hours = len(normal_windows) * 10 / 3600   # each slide = 10 s of new time
    false_alarms = defaultdict(list)
    for inc in incidents:
        if not in_incident(inc["detected_at"]):
            first_method = "rule" if inc["first_rule_at"] == inc["detected_at"] else "ml"
            false_alarms[first_method].append({"id": inc["_id"], "subsystem": inc["subsystem"], "detected_at": inc["detected_at"].isoformat(),
                                               "rules": inc["rules"], "method": inc["method"],
                                               "ml_max_score": inc["ml"]["max_score"], "probable_cause": inc["probable_cause"]})

    result = {
        "run_id": a.run_id, "split": exp.get("split") if exp else None, "status": exp.get("status") if exp else None,
        "model_version": manifest["model_version"], "artifact_sha256": manifest["artifact"]["sha256"],
        "thresholds": manifest["thresholds"], "rules_params": manifest["rules"]["params"],
        "dataset": {"windows": len(keys), "normal": len(normal_windows),
                    "anomalous": sum(1 for k in keys if labels[k][0] == "anomalous"),
                    "transition_excluded": sum(1 for k in keys if labels[k][0] == "transition"),
                    "injections": len(injections), "raw_availability_events": len(raw),
                    "normal_time_h": round(normal_hours, 3)},
        "window_level": window_metrics, "ml_window_level_by_subsystem": ml_by_sub,
        "episodes": episodes,
        "false_alarm_incidents_in_normal_time": {k: v for k, v in false_alarms.items()},
        "false_alarm_incidents_per_hour": {k: (len(v) / normal_hours if normal_hours else None) for k, v in false_alarms.items()},
    }
    (out_dir / "metrics.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    with open(out_dir / "windows.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["window_start", "label", "scenario", "rule_anomaly", "rules", "ml_anomaly", "ml_alert"]
                   + [f"score_{s}" for s in SUBSYSTEMS] + [f"threshold_{s}" for s in SUBSYSTEMS])
        for k in keys:
            d = docs[k]
            w.writerow([k.isoformat(), labels[k][0], labels[k][1] or "", int(d["rule_anomaly"]),
                        "|".join(sorted({h["rule"] for h in d["rules"]})), int(d["ml_anomaly"]), "|".join(d["ml_alert"])]
                       + [("" if d["ml"][s]["score"] is None else f"{d['ml'][s]['score']:.4f}") for s in SUBSYSTEMS]
                       + [f"{d['ml'][s]['threshold']:.4f}" for s in SUBSYSTEMS])
    with open(out_dir / "incidents.json", "w", encoding="utf-8") as f:
        json.dump(incidents, f, indent=2, default=str)
    plots(out_dir, keys, docs, labels, injections, window_metrics)
    print(json.dumps({"dataset": result["dataset"],
                      "window_level": {k: {m: (round(v[m], 3) if isinstance(v[m], float) else v[m])
                                           for m in ("tp", "fp", "fn", "tn", "precision", "recall", "f1", "fpr")}
                                       for k, v in window_metrics.items()},
                      "false_alarms_per_hour": result["false_alarm_incidents_per_hour"]}, indent=1, default=str))
    for e in episodes:
        print(e["scenario"], e["t_inject"][11:19], f"{e['duration_s']:.0f}s",
              " | ".join(f"{m}: {'yes' if e[m]['detected_expected_subsystem'] else 'NO'}"
                         f"{'' if e[m]['delay_s'] is None else ' %+.0fs' % e[m]['delay_s']}" for m in ("rules_fast", "rules_window", "ml", "combined")),
              "| resolved", e["incident_resolved_after_restore_s"])


def plots(out_dir, keys, docs, labels, injections, window_metrics):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(len(SUBSYSTEMS), 1, figsize=(12, 7), sharex=True)
    colors = {"datanode": "tab:red", "cpu": "tab:orange", "kafka-lag": "tab:purple"}
    for ax, sub in zip(axes, SUBSYSTEMS):
        xs = [k for k in keys if docs[k]["ml"][sub]["score"] is not None]
        ax.plot(xs, [docs[k]["ml"][sub]["score"] for k in xs], lw=1, color="tab:blue", label="IF score")
        ax.axhline(docs[keys[0]]["ml"][sub]["threshold"], color="k", ls="--", lw=1, label="threshold")
        for inj in injections:
            ax.axvspan(inj["t_inject"], inj["t_restore"], color=colors[inj["scenario"]], alpha=0.25)
        ax.set_ylabel(f"{sub}\nscore")
    handles = [plt.Rectangle((0, 0), 1, 1, color=c, alpha=0.25) for c in colors.values()]
    axes[0].legend(handles + axes[0].get_lines()[:2], list(colors) + ["IF score", "threshold"], loc="upper right", fontsize=7, ncol=5)
    axes[0].set_title("Isolation Forest scores per subsystem (shaded = injected incident, ground truth)")
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(out_dir / "scores_timeline.png", dpi=110)
    plt.close(fig)
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.4))
    for ax, name in zip(axes, ("rules", "ml", "combined")):
        m = window_metrics[name]
        mat = [[m["tn"], m["fp"]], [m["fn"], m["tp"]]]
        ax.imshow(mat, cmap="Blues")
        for i in range(2):
            for j in range(2):
                ax.text(j, i, mat[i][j], ha="center", va="center", fontsize=12)
        ax.set_xticks([0, 1], ["pred normal", "pred anomaly"])
        ax.set_yticks([0, 1], ["normal", "anomalous"])
        ax.set_title(f"{name}  P={m['precision'] or 0:.2f} R={m['recall'] or 0:.2f}")
    fig.tight_layout()
    fig.savefig(out_dir / "confusion_matrices.png", dpi=110)
    plt.close(fig)


if __name__ == "__main__":
    main()
