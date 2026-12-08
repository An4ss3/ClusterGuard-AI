"""Pure helpers for the ClusterGuard dashboard (no Streamlit, no MongoDB): unit-testable."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

import pandas as pd

FRESH_S = 20          # raw telemetry younger than this is "fresh" (collector period 5 s)
STALE_S = 120         # older than this: "no recent data"
EXPECTED_DATANODES = 2
EXPECTED_WORKERS = 2
LAG_WARN = 1000       # same threshold as rule R6

GROUPS = {
    "HDFS": ["cg-namenode", "cg-datanode1", "cg-datanode2"],
    "YARN": ["cg-resourcemanager", "cg-nodemanager"],
    "Spark": ["cg-spark-master", "cg-spark-worker-1", "cg-spark-worker-2"],
    "Kafka": ["cg-zookeeper", "cg-kafka", "cg-kafka-producer", "cg-kafka-consumer"],
    "Pipeline": ["cg-collector", "cg-docker-proxy", "cg-streaming", "cg-writer", "cg-detector", "cg-mongodb", "cg-dashboard"],
    "Workloads": ["cg-hdfs-workload", "cg-spark-workload"],
}
SEVERITY_RANK = {"critical": 2, "warning": 1, "info": 0}
SCORE_NOTE = ("Isolation Forest anomaly score: higher = more unusual than the normal traffic seen in training. "
              "It is a relative score, not a probability.")
ASSOCIATION_NOTE = ("Features listed with an alert are the ones that deviate most from training data (z-score). "
                    "They are observed associations, not a proven cause.")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def freshness(last_ts: datetime | None, now: datetime) -> tuple[str, float | None]:
    """('fresh'|'stale'|'no data', age_s)."""
    if last_ts is None:
        return "no data", None
    age = (now - last_ts).total_seconds()
    if age <= FRESH_S:
        return "fresh", age
    if age <= STALE_S:
        return "stale", age
    return "no data", age


def sanitize(msg: str) -> str:
    """Remove credentials from connection strings that may appear in error messages."""
    return re.sub(r"(mongodb(\+srv)?://)[^@/\s]+@", r"\1<redacted>@", str(msg))


def value(latest: pd.DataFrame, entity: str, metric: str):
    """Latest value for (entity, metric) or None (never 0 for a missing measurement)."""
    if latest is None or latest.empty:
        return None
    row = latest[(latest["entity"] == entity) & (latest["metric"] == metric)]
    return None if row.empty else float(row.iloc[-1]["value"])


def container_state(latest: pd.DataFrame, name: str) -> str:
    up = value(latest, name, "up")
    if up is None:
        return "unknown"
    if up == 0:
        return "down"
    paused = value(latest, name, "paused")
    return "paused" if paused == 1 else "up"


def subsystem_status(latest: pd.DataFrame) -> dict:
    lag = value(latest, "cg-workload-consumer/cg.workload.events", "lag")
    live = value(latest, "namenode", "live_datanodes")
    workers = value(latest, "spark-master", "alive_workers")
    active = value(latest, "resourcemanager", "active_nodes")

    def lvl(v, ok):
        return "unknown" if v is None else ("ok" if ok(v) else "critical")
    return {
        "hdfs": {"value": live, "expected": EXPECTED_DATANODES, "state": lvl(live, lambda v: v >= EXPECTED_DATANODES)},
        "spark": {"value": workers, "expected": EXPECTED_WORKERS, "state": lvl(workers, lambda v: v >= EXPECTED_WORKERS)},
        "kafka": {"value": lag, "state": "unknown" if lag is None else ("ok" if lag <= LAG_WARN else "warning")},
        "yarn": {"value": active, "expected": 1, "state": lvl(active, lambda v: v >= 1)},
    }


def global_status(subsys: dict, open_incidents: list[dict], fresh: str, down_containers: list[str]) -> tuple[str, str]:
    """('critical'|'warning'|'healthy'|'unknown', reason)."""
    if fresh == "no data":
        return "unknown", "no recent telemetry"
    sev = max((SEVERITY_RANK.get(i.get("severity"), 0) for i in open_incidents), default=-1)
    if sev == 2 or down_containers or any(s["state"] == "critical" for s in subsys.values()):
        reasons = [f"{len(open_incidents)} open incident(s)"] if open_incidents else []
        reasons += [f"down: {', '.join(down_containers)}"] if down_containers else []
        return "critical", "; ".join(reasons) or "service below expected capacity"
    if sev == 1 or fresh == "stale" or any(s["state"] == "warning" for s in subsys.values()):
        return "warning", ("open warning incident" if sev == 1 else "telemetry stale" if fresh == "stale" else "Kafka lag high")
    return "healthy", "all monitored services nominal"


def incident_view(inc: dict, at: datetime) -> dict | None:
    """State of an incident as seen at time `at` (None = not yet detected). Used by replay and live."""
    det = inc.get("detected_at")
    if det is None or det > at:
        return None
    res = inc.get("resolved_at")
    resolved = res is not None and res <= at
    end = res if resolved else at
    v = dict(inc)
    v["status"] = "resolved" if resolved else "open"
    v["duration_s"] = max(0.0, (end - inc["start"]).total_seconds())
    if not resolved:
        v["resolved_at"] = None
    return v


def with_gaps(df: pd.DataFrame, step_s: int = 10, key: str = "window_start", by: str = "series") -> pd.DataFrame:
    """Insert NaN rows where consecutive points are more than 1.5 steps apart, so line charts
    show missing measurements as gaps instead of interpolating across them."""
    if df.empty:
        return df
    out = []
    for _, g in df.sort_values(key).groupby(by, sort=False):
        out.append(g)
        dt = g[key].diff().dt.total_seconds()
        gap_rows = g[dt > step_s * 1.5]
        if not gap_rows.empty:
            filler = gap_rows.copy()
            filler[key] = filler[key] - pd.Timedelta(seconds=step_s)
            for c in filler.columns:
                if c not in (key, by) and pd.api.types.is_numeric_dtype(filler[c]):
                    filler[c] = float("nan")
            out.append(filler)
    return pd.concat(out).sort_values([by, key])


def fmt_duration(s: float | None) -> str:
    if s is None:
        return "–"
    s = int(round(s))
    return f"{s // 60} min {s % 60:02d} s" if s >= 60 else f"{s} s"


def fmt_value(v, unit: str = "") -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "n/a"
    if unit in ("bool",):
        return "yes" if v >= 1 else "no"
    if abs(v) >= 1000:
        return f"{v:,.0f} {unit}".strip()
    return f"{v:.1f} {unit}".strip() if abs(v) < 100 else f"{v:.0f} {unit}".strip()


def range_bounds(end: datetime, minutes: int) -> tuple[datetime, datetime]:
    return end - timedelta(minutes=minutes), end
