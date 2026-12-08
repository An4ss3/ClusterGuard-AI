"""Isolation Forest models per subsystem: build matrices, fit, score, threshold, explain.

Score direction: `score = -IsolationForest.score_samples(x)`, in (0, 1]; higher = more anomalous
(about 0.5 for typical points, close to 1 for points isolated in very few splits). It is NOT a
probability and is not calibrated as one. The decision threshold per subsystem is chosen on the
calibration run only (see `choose_threshold`).
"""
from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict

import numpy as np

from cg.mlfeatures import FEATURES, MAX_MISSING_FRACTION, SUBSYSTEMS, feature_name, impute, index_rows, raw_vector

IF_PARAMS = {"n_estimators": 200, "max_samples": "auto", "contamination": "auto", "max_features": 1.0,
             "bootstrap": False, "random_state": 42}


def group_windows(rows) -> dict:
    """feature docs -> {window_start: index_rows(docs)} (window_start as given)."""
    by = defaultdict(list)
    for r in rows:
        by[r["window_start"]].append(r)
    return {w: index_rows(rs) for w, rs in by.items()}


def matrix(windows: dict, subsystem: str) -> tuple[list, np.ndarray, list[list[str]]]:
    """Return (window keys sorted, raw matrix with NaN for missing, missing names per row)."""
    keys = sorted(windows)
    vals, miss = [], []
    for k in keys:
        v, m = raw_vector(windows[k], subsystem)
        vals.append([np.nan if x is None else x for x in v])
        miss.append(m)
    return keys, np.array(vals, dtype=float), miss


class SubsystemModel:
    def __init__(self, subsystem: str):
        self.subsystem = subsystem
        self.features = [feature_name(f) for f in FEATURES[subsystem]]
        self.medians: list[float] = []
        self.mean: list[float] = []
        self.scale: list[float] = []
        self.forest = None
        self.threshold: float | None = None

    def fit(self, X: np.ndarray):
        from sklearn.ensemble import IsolationForest
        if np.isnan(X).any():
            raise ValueError(f"{self.subsystem}: training matrix has missing values")
        self.medians = np.median(X, axis=0).tolist()
        self.mean = X.mean(axis=0).tolist()
        sd = X.std(axis=0)
        self.scale = np.where(sd > 0, sd, 1.0).tolist()
        self.forest = IsolationForest(**IF_PARAMS).fit(X)
        return self

    def score_matrix(self, X: np.ndarray) -> np.ndarray:
        Xi = np.where(np.isnan(X), np.array(self.medians), X)
        return -self.forest.score_samples(Xi)

    def score_one(self, vals: list[float | None]) -> dict:
        """Score one window. Returns score=None when too many features are missing."""
        n_missing = sum(v is None for v in vals)
        if n_missing / len(vals) > MAX_MISSING_FRACTION:
            return {"score": None, "anomaly": None, "missing": n_missing, "z": {}}
        x = impute(vals, self.medians)
        s = float(-self.forest.score_samples(np.array([x]))[0])
        z = {name: (xv - m) / sc for name, xv, m, sc, raw in zip(self.features, x, self.mean, self.scale, vals) if raw is not None}
        return {"score": s, "anomaly": None if self.threshold is None else s > self.threshold,
                "missing": n_missing, "z": z}


def choose_threshold(calib_scores: np.ndarray, target_fpr: float) -> tuple[float, dict]:
    """Smallest threshold with empirical calibration FPR <= target_fpr.

    With n calibration windows, allow k = floor(target_fpr * n) windows above the threshold:
    threshold = the (k+1)-th highest calibration score (strict `score > threshold` = anomaly).
    """
    s = np.sort(np.asarray(calib_scores, dtype=float))[::-1]
    n = len(s)
    k = int(math.floor(target_fpr * n))
    tau = float(s[min(k, n - 1)])
    return tau, {"n_calibration_windows": n, "allowed_exceedances": k, "observed_calib_fpr": float((s > tau).mean()),
                 "calib_score_max": float(s[0]), "calib_score_p50": float(np.median(s))}


def explain(z: dict, top: int = 3) -> list[dict]:
    return [{"feature": k, "z": round(v, 2)} for k, v in sorted(z.items(), key=lambda kv: -abs(kv[1]))[:top]]


def file_sha256(path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def schema_hash() -> str:
    return hashlib.sha256(json.dumps(FEATURES, sort_keys=True).encode()).hexdigest()[:16]


__all__ = ["SUBSYSTEMS", "SubsystemModel", "IF_PARAMS", "group_windows", "matrix", "choose_threshold", "explain"]
