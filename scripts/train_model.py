"""Build the train-01 dataset, fit the Isolation Forest models, calibrate thresholds on calib-01.

  python scripts/train_model.py dataset            # dataset manifest + quality summary (results/)
  python scripts/train_model.py train              # fit on clean train-01 -> models/if-v1/
  python scripts/train_model.py calibrate          # thresholds from the calibration run only (calib-03), then FREEZE

Original experiment exports in data/experiments/ are read-only inputs and are never modified.
"""
from __future__ import annotations

import argparse
import gzip
import json
import platform
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))

import numpy as np  # noqa: E402

from cg import rules  # noqa: E402
from cg.mlfeatures import FEATURES, MAX_MISSING_FRACTION, SUBSYSTEMS, feature_name  # noqa: E402
from cg.mlmodel import IF_PARAMS, SubsystemModel, choose_threshold, file_sha256, group_windows, matrix, schema_hash  # noqa: E402

VERSION = "if-v1"
MODEL_DIR = ROOT / "models" / VERSION
RESULTS = ROOT / "results"
EXP = ROOT / "data" / "experiments"
TARGET_FPR = 0.01   # per subsystem, per window, on calibration data


def load_rows(run_id: str) -> list[dict]:
    return [json.loads(line) for line in gzip.open(EXP / run_id / "features.jsonl.gz", "rt", encoding="utf-8")]


def clean_windows(rows: list[dict]) -> tuple[dict, dict]:
    """Synchronized clean windows: drop every window in which ANY series has fewer samples than
    expected (collector gap), any contaminated row, and probe (source=test) rows."""
    rows = [r for r in rows if r["source"] != "test"]
    incomplete = {r["window_start"] for r in rows if r.get("expected_count") and r["count"] < r["expected_count"]}
    contaminated = {r["window_start"] for r in rows if r.get("contaminated")}
    drop = incomplete | contaminated
    kept = [r for r in rows if r["window_start"] not in drop]
    info = {"windows_total": len({r["window_start"] for r in rows}), "rows_total": len(rows),
            "windows_excluded_incomplete": sorted(incomplete), "windows_excluded_contaminated": sorted(contaminated),
            "windows_kept": len({r["window_start"] for r in kept}), "rows_kept": len(kept)}
    return group_windows(kept), info


def cmd_dataset(_a):
    RESULTS.mkdir(exist_ok=True)
    src = EXP / "train-01"
    rows = load_rows("train-01")
    summary = json.loads((src / "summary.json").read_text(encoding="utf-8"))
    windows, info = clean_windows(rows)
    keys = sorted(windows)
    per_sub = {}
    for sub in SUBSYSTEMS:
        _, X, miss = matrix(windows, sub)
        per_sub[sub] = {
            "features": [feature_name(f) for f in FEATURES[sub]],
            "observations": int(X.shape[0]), "missing_values": int(np.isnan(X).sum()),
            "stats": {feature_name(f): {"mean": float(np.nanmean(X[:, i])), "std": float(np.nanstd(X[:, i])),
                                        "min": float(np.nanmin(X[:, i])), "p50": float(np.nanmedian(X[:, i])),
                                        "p99": float(np.nanpercentile(X[:, i], 99)), "max": float(np.nanmax(X[:, i]))}
                      for i, f in enumerate(FEATURES[sub])},
        }
    manifest = {
        "dataset": "train-01-clean-v1", "created_at": datetime.now(timezone.utc).isoformat(),
        "source_run": "train-01", "split": "train",
        "source_files": {p.name: {"sha256": file_sha256(p), "bytes": p.stat().st_size} for p in sorted(src.iterdir())},
        "source_summary": {k: summary[k] for k in ("start", "end", "duration_min", "raw_measurements", "feature_rows",
                                                   "windows", "series", "contaminated_rows", "guard_violations")},
        "selection": {
            "rule": "keep windows fully inside [run_start, run_end] (done by the recorder); drop every window in which any "
                    "series has count < expected_count (collector gap) or any row is contaminated; drop source=test",
            **info, "series": len({(r['source'], r['entity'], r['metric']) for r in rows if r['source'] != 'test'}),
        },
        "observation_unit": "one 30 s window (slide 10 s): consecutive windows overlap by 20 s, so observations are "
                            "correlated; 264 windows correspond to about 44 min of operation, not 264 independent samples",
        "first_window": str(keys[0]), "last_window": str(keys[-1]),
        "excluded_from_features": ["identifiers (feature_id, window_id, entity names as values)", "timestamps",
                                   "run ids / split", "injection labels", "binary availability metrics (up, endpoint_up, "
                                   "live_datanodes, alive_workers): rule inputs only"],
        "missing_data_policy": "training matrix must have no missing value (verified); at inference a missing feature is "
                               f"imputed with the training median and listed in the alert; if more than {MAX_MISSING_FRACTION:.0%} "
                               "of a subsystem's features are missing the subsystem is reported as not scored",
        "feature_schema_hash": schema_hash(), "subsystems": per_sub,
    }
    assert info["windows_kept"] == 264 and info["rows_kept"] == 104544, info
    (RESULTS / "dataset_manifest.json").write_text(json.dumps(manifest, indent=2, default=str), encoding="utf-8")
    lines = ["# train-01 dataset quality summary", "",
             f"- Source: run `train-01`, {summary['start']} → {summary['end']} ({summary['duration_min']} min), "
             f"{summary['raw_measurements']:,} raw measurements, {summary['feature_rows']:,} feature rows, "
             f"{summary['windows']} windows, {summary['series']} series.",
             f"- Excluded windows (collector gap, Docker API timeout at 15:59:45): {', '.join(str(w)[11:19] for w in info['windows_excluded_incomplete'])}.",
             f"- Clean dataset: **{info['windows_kept']} windows**, {info['rows_kept']:,} feature rows "
             f"({info['rows_kept'] // info['windows_kept']} per window), 0 contaminated, 0 missing values in the model matrices.",
             "- One ML observation = one window. Windows overlap by 20 s, so they are not independent samples.", "",
             "| Subsystem | Feature | mean | std | min | p99 | max |", "|---|---|---|---|---|---|---|"]
    for sub, d in per_sub.items():
        for name, s in d["stats"].items():
            lines.append(f"| {sub} | `{name}` | {s['mean']:.2f} | {s['std']:.2f} | {s['min']:.2f} | {s['p99']:.2f} | {s['max']:.2f} |")
    (RESULTS / "dataset_quality.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(json.dumps(info, default=str)[:400])
    print("wrote results/dataset_manifest.json, results/dataset_quality.md")


def cmd_train(_a):
    import joblib
    import sklearn
    windows, info = clean_windows(load_rows("train-01"))
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    models, train_scores = {}, {}
    for sub in SUBSYSTEMS:
        _, X, _ = matrix(windows, sub)
        m = SubsystemModel(sub).fit(X)
        models[sub] = m
        s = m.score_matrix(X)
        train_scores[sub] = {"min": float(s.min()), "p50": float(np.median(s)), "p99": float(np.percentile(s, 99)), "max": float(s.max())}
        print(f"{sub:8} n={X.shape[0]} d={X.shape[1]} train score p50={np.median(s):.3f} max={s.max():.3f}")
    joblib.dump(models, MODEL_DIR / "models.joblib")
    manifest = {
        "model_version": VERSION, "status": "trained, not calibrated", "trained_at": datetime.now(timezone.utc).isoformat(),
        "trained_on": {"run": "train-01", "dataset": "train-01-clean-v1", "windows": info["windows_kept"],
                       "dataset_manifest_sha256": file_sha256(RESULTS / "dataset_manifest.json")},
        "algorithm": "sklearn.ensemble.IsolationForest, one model per subsystem", "hyperparameters": IF_PARAMS,
        "preprocessing": "no transformation for the forest (Isolation Forest is invariant to per-feature linear scaling); "
                         "missing -> training median; StandardScaler statistics (mean, std) stored for z-score explanations",
        "score": "score = -score_samples(x) in (0, 1], higher = more anomalous; not a probability",
        "features": {sub: [feature_name(f) for f in FEATURES[sub]] for sub in SUBSYSTEMS},
        "feature_schema_hash": schema_hash(), "train_score_summary": train_scores,
        "artifact": {"file": "models.joblib", "sha256": file_sha256(MODEL_DIR / "models.joblib")},
        "environment": {"python": platform.python_version(), "scikit_learn": sklearn.__version__, "numpy": np.__version__},
        "rules": {"version": rules.RULES_VERSION, "params": rules.PARAMS},
    }
    (MODEL_DIR / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"wrote {MODEL_DIR / 'models.joblib'} and manifest.json")


def replay_rules(windows: dict) -> list[tuple]:
    """Rule hits per window in time order (same history logic as the live detector)."""
    hist, out = [], []
    for k in sorted(windows):
        hits = rules.evaluate_window(windows[k], hist)
        hist = (hist + [rules.window_state(windows[k])])[-5:]
        out.append((k, hits))
    return out


def cmd_calibrate(a):
    import joblib
    manifest_path = MODEL_DIR / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if manifest.get("frozen") and not a.force:
        raise SystemExit("model is frozen; refusing to recalibrate")
    models = joblib.load(MODEL_DIR / "models.joblib")
    rows = [r for r in load_rows(a.run) if r["source"] != "test"]
    windows = group_windows(rows)
    incomplete = sorted({r["window_start"] for r in rows if r.get("expected_count") and r["count"] < r["expected_count"]})
    calib = {"run": a.run, "windows": len(windows), "windows_with_incomplete_series": len(incomplete),
             "note": "all calibration windows are scored, including incomplete ones, because the live detector sees them too",
             "target_fpr_per_subsystem": TARGET_FPR,
             "source_files": {p.name: file_sha256(p) for p in sorted((EXP / a.run).iterdir())}, "subsystems": {}}
    for sub, m in models.items():
        _, X, miss = matrix(windows, sub)
        s = m.score_matrix(X)
        tau, d = choose_threshold(s, TARGET_FPR)
        m.threshold = tau
        calib["subsystems"][sub] = {"threshold": tau, **d, "missing_values": int(np.isnan(X).sum())}
        print(f"{sub:8} threshold={tau:.4f} calib max={d['calib_score_max']:.4f} n={d['n_calibration_windows']} "
              f"allowed={d['allowed_exceedances']} observed_fpr={d['observed_calib_fpr']:.3f}")
    rule_fp = Counter(h["rule"] for _, hits in replay_rules(windows) for h in hits)
    calib["rules_on_calibration"] = {"windows_with_any_rule_hit": sum(1 for _, h in replay_rules(windows) if h), "hits_by_rule": dict(rule_fp)}
    print(f"rules on {a.run} (normal traffic):", calib["rules_on_calibration"])
    joblib.dump(models, MODEL_DIR / "models.joblib")
    manifest.update({"status": "calibrated and frozen", "frozen": True, "frozen_at": datetime.now(timezone.utc).isoformat(),
                     "thresholds": {sub: models[sub].threshold for sub in models}, "calibration": calib,
                     "alerting": {"ml_window_anomaly": "score > threshold for the subsystem",
                                  "ml_alert": "2 consecutive anomalous windows of the same subsystem (incident builder)",
                                  "ml_alert_clear": "2 consecutive non-anomalous windows"},
                     "artifact": {"file": "models.joblib", "sha256": file_sha256(MODEL_DIR / "models.joblib")},
                     "rules": {"version": rules.RULES_VERSION, "params": rules.PARAMS}})
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print("FROZEN", manifest["artifact"]["sha256"][:16], "manifest written")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["dataset", "train", "calibrate"])
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--run", default="calib-03", help="calibration run (normal traffic only)")
    a = ap.parse_args()
    {"dataset": cmd_dataset, "train": cmd_train, "calibrate": cmd_calibrate}[a.cmd](a)


if __name__ == "__main__":
    main()
