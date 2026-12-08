"""Data sources for the dashboard.

LiveSource   : MongoDB (read-only user), bounded queries only.
ReplaySource : versioned, sanitized artifacts of the recorded test-01 experiment (no cluster needed).
Both return the same shapes so the pages do not care which one is active.
"""
from __future__ import annotations

import gzip
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

ROOT = Path(os.environ.get("CG_DASH_ROOT", Path(__file__).resolve().parents[1]))
RESULTS = ROOT / "results"
MANIFEST = ROOT / "models" / "if-v1" / "manifest.json"
SUBSYSTEMS = ["compute", "hdfs", "kafka"]
MAX_ROWS = 30000


def _dt(v):
    if v is None or v == "" or (isinstance(v, float) and pd.isna(v)):
        return None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(v).replace("Z", "+00:00")).astimezone(timezone.utc)


def load_manifest() -> dict:
    try:
        m = json.loads(MANIFEST.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    # only non-sensitive, display-relevant fields
    return {k: m.get(k) for k in ("model_version", "status", "frozen_at", "thresholds", "features", "hyperparameters",
                                  "score", "trained_on", "alerting", "rules", "feature_schema_hash")} | {
        "artifact_sha256": (m.get("artifact") or {}).get("sha256"), "calibration_run": (m.get("calibration") or {}).get("run")}


def load_json(rel: str):
    try:
        return json.loads((RESULTS / rel).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _incident(d: dict) -> dict:
    d = dict(d)
    for k in ("start", "detected_at", "first_rule_at", "first_ml_at", "first_fast_at", "resolved_at", "last_signal_at", "updated_at"):
        d[k] = _dt(d.get(k))
    d.setdefault("ml", {})
    return d


class LiveSource:
    mode = "LIVE"

    def __init__(self, uri: str, dbname: str):
        from pymongo import MongoClient
        self.client = MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=2500, connectTimeoutMS=2500,
                                  socketTimeoutMS=8000, appname="cg-dashboard", maxPoolSize=4)
        self.db = self.client[dbname]

    def clock(self) -> datetime:
        return datetime.now(timezone.utc)

    def ping(self):
        self.client.admin.command("ping")

    def latest(self, seconds: int = 30) -> pd.DataFrame:
        now = self.clock()
        since = now - timedelta(seconds=seconds)
        # exclude test probes (source "test") and anything timestamped in the future
        docs = list(self.db.metrics.find({"ts": {"$gte": since, "$lte": now + timedelta(seconds=10)}, "meta.source": {"$ne": "test"}},
                                         {"_id": 0, "ts": 1, "meta": 1, "value": 1, "status": 1})
                    .limit(6000))
        if not docs:
            return pd.DataFrame(columns=["source", "entity", "metric", "unit", "value", "ts", "status"])
        df = pd.DataFrame([{**d["meta"], "value": d["value"], "ts": d["ts"], "status": d.get("status")} for d in docs])
        return df.sort_values("ts").groupby(["source", "entity", "metric"], as_index=False).last()

    def last_raw_ts(self):
        d = self.db.metrics.find_one({"ts": {"$lte": self.clock() + timedelta(seconds=10)}, "meta.source": {"$ne": "test"}},
                                     {"ts": 1}, sort=[("ts", -1)])
        return d["ts"] if d else None

    def series(self, pairs: list[tuple[str, str]], start: datetime, end: datetime) -> pd.DataFrame:
        if not pairs:
            return pd.DataFrame()
        q = {"$or": [{"entity": e, "metric": m} for e, m in pairs], "window_start": {"$gte": start, "$lte": end}, "source": {"$ne": "test"}}
        docs = list(self.db.features.find(q, {"_id": 0, "window_start": 1, "source": 1, "entity": 1, "metric": 1, "unit": 1,
                                              "avg": 1, "max": 1, "min": 1, "last": 1}).limit(MAX_ROWS))
        return pd.DataFrame(docs)

    def detections(self, start: datetime, end: datetime) -> pd.DataFrame:
        docs = list(self.db.detections.find({"window_start": {"$gte": start, "$lte": end}},
                                            {"window_start": 1, "ml": 1, "rules": 1, "ml_alert": 1, "available_at": 1,
                                             "model_version": 1}).sort("window_start", 1).limit(2200))
        rows = []
        for d in docs:
            for s in SUBSYSTEMS:
                m = (d.get("ml") or {}).get(s) or {}
                rows.append({"window_start": d["window_start"], "subsystem": s, "score": m.get("score"),
                             "threshold": m.get("threshold"), "anomaly": m.get("anomaly"), "streak": m.get("streak"),
                             "top": m.get("top") or [], "missing": m.get("missing") or [],
                             "rules": sorted({h["rule"] for h in d.get("rules") or []}),
                             "ml_alert": s in (d.get("ml_alert") or []), "model_version": d.get("model_version")})
        return pd.DataFrame(rows)

    def incidents(self, limit: int = 200) -> list[dict]:
        return [_incident(d) for d in self.db.incidents.find({}).sort("start", -1).limit(limit)]

    def injections(self, limit: int = 30) -> list[dict]:
        return [{**d, "t_inject": _dt(d.get("t_inject")), "t_restore": _dt(d.get("t_restore")),
                 "t_recovered": _dt(d.get("t_recovered"))}
                for d in self.db.injections.find({}, {"observations": 0, "baseline": 0}).sort("t_inject", -1).limit(limit)]


class ReplaySource:
    """Historical test-01 recording. `cursor` = replay clock (data time); nothing after it is shown."""
    mode = "REPLAY"

    def __init__(self, run_id: str = "test-01"):
        self.run_id = run_id
        self.meta = load_json(f"replay/{run_id}.replay.json") or {}
        with gzip.open(RESULTS / "replay" / f"{run_id}.features.csv.gz", "rt", encoding="utf-8") as f:
            df = pd.read_csv(f)
        df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
        self.features = df
        w = pd.read_csv(RESULTS / "eval" / run_id / "windows.csv")
        w["window_start"] = pd.to_datetime(w["window_start"], utc=True)
        self.windows = w
        self._incidents = [_incident(d) for d in json.loads((RESULTS / "eval" / run_id / "incidents.json").read_text(encoding="utf-8"))]
        inj = json.loads((RESULTS / "runs" / f"{run_id}.injections.json").read_text(encoding="utf-8"))
        self._injections = [{**d, "t_inject": _dt(d.get("t_inject")), "t_restore": _dt(d.get("t_restore")),
                             "t_recovered": _dt(d.get("t_recovered"))} for d in inj]
        self.window_starts = sorted(self.features["window_start"].unique())
        self.cursor = pd.Timestamp(self.window_starts[-1]).to_pydatetime() + timedelta(seconds=30)

    @property
    def start(self) -> datetime:
        return pd.Timestamp(self.window_starts[0]).to_pydatetime()

    @property
    def end(self) -> datetime:
        return pd.Timestamp(self.window_starts[-1]).to_pydatetime() + timedelta(seconds=30)

    def clock(self) -> datetime:
        return self.cursor

    def ping(self):
        return True

    def last_raw_ts(self):
        return self.cursor

    def latest(self, seconds: int = 30) -> pd.DataFrame:
        done = self.features[self.features["window_start"] + pd.Timedelta(seconds=30) <= self.cursor]
        if done.empty:
            return pd.DataFrame(columns=["source", "entity", "metric", "unit", "value", "ts", "status"])
        last = done[done["window_start"] == done["window_start"].max()].copy()
        last["value"] = last["last"]
        last["ts"] = last["window_start"] + pd.Timedelta(seconds=30)
        last["status"] = None
        return last[["source", "entity", "metric", "unit", "value", "ts", "status"]]

    def series(self, pairs, start, end) -> pd.DataFrame:
        f = self.features
        end = min(end, self.cursor - timedelta(seconds=30))
        mask = (f["window_start"] >= start) & (f["window_start"] <= end)
        keys = pd.MultiIndex.from_tuples(pairs)
        sel = f[mask]
        return sel[pd.MultiIndex.from_frame(sel[["entity", "metric"]]).isin(keys)].copy()

    def detections(self, start, end) -> pd.DataFrame:
        w = self.windows
        end = min(end, self.cursor - timedelta(seconds=30))
        w = w[(w["window_start"] >= start) & (w["window_start"] <= end)]
        rows = []
        for _, r in w.iterrows():
            alerts = str(r["ml_alert"]) if isinstance(r["ml_alert"], str) else ""
            rules = str(r["rules"]) if isinstance(r["rules"], str) else ""
            for s in SUBSYSTEMS:
                sc = r[f"score_{s}"]
                th = r[f"threshold_{s}"]
                rows.append({"window_start": r["window_start"], "subsystem": s, "score": None if pd.isna(sc) else float(sc),
                             "threshold": float(th), "anomaly": None if pd.isna(sc) else bool(sc > th), "streak": None,
                             "top": [], "missing": [], "rules": [x for x in rules.split("|") if x],
                             "ml_alert": s in alerts.split("|"), "label": r["label"], "scenario": r["scenario"]})
        return pd.DataFrame(rows)

    def incidents(self, limit: int = 200) -> list[dict]:
        from logic import incident_view
        out = [v for v in (incident_view(i, self.cursor) for i in self._incidents) if v]
        return sorted(out, key=lambda d: d["start"], reverse=True)[:limit]

    def injections(self, limit: int = 30) -> list[dict]:
        return sorted([i for i in self._injections if i["t_inject"] <= self.cursor], key=lambda d: d["t_inject"], reverse=True)[:limit]
