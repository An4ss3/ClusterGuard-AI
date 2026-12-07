"""Shared helpers: event schema, identifiers, time and env handling.

Pure Python (no third-party imports) so it can be unit-tested on the host.
"""
from __future__ import annotations

import math
import os
from datetime import datetime, timezone

RAW_SCHEMA = "cg.metric.v1"
FEATURE_SCHEMA = "cg.feature.v1"

TOPIC_RAW = "cg.metrics.raw"
TOPIC_FEATURES = "cg.features"
TOPIC_WORKLOAD = "cg.workload.events"

# endpoint_up status values: the first two mean "service not reachable",
# the last three mean "service answered but collection failed".
STATUS_OK = "ok"
STATUS_UNAVAILABLE = "unavailable"   # connection refused, DNS failure, container not running
STATUS_TIMEOUT = "timeout"           # no answer within the scrape timeout
STATUS_HTTP_ERROR = "http_error"     # answered with HTTP >= 400
STATUS_MALFORMED = "malformed"       # answered, but payload not parseable / expected fields missing
STATUS_COLLECTOR_ERROR = "collector_error"  # bug or unexpected exception inside the collector
SERVICE_DOWN_STATUSES = {STATUS_UNAVAILABLE, STATUS_TIMEOUT}
COLLECTION_FAILURE_STATUSES = {STATUS_HTTP_ERROR, STATUS_MALFORMED, STATUS_COLLECTOR_ERROR}

REQUIRED_RAW_FIELDS = ("schema", "ts", "ts_ms", "source", "entity", "metric", "value", "unit")
REQUIRED_FEATURE_FIELDS = (
    "schema", "feature_id", "window_id", "window_start", "window_end", "window_start_ms",
    "source", "entity", "metric", "unit", "avg", "min", "max", "std", "first", "last",
    "change", "count",
)


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, str(default)))


def env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, str(default)))


def iso_ms(ts_ms: int) -> str:
    """UTC ISO-8601 with milliseconds and Z suffix."""
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts_ms % 1000:03d}Z"


def parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def make_event(ts_ms: int, source: str, entity: str, metric: str, value, unit: str,
               status: str | None = None, seq: int | None = None) -> dict | None:
    """Build a cg.metric.v1 event. Returns None if value is not a finite number
    (missing measurements are dropped, never replaced by 0)."""
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v):
        return None
    ev = {"schema": RAW_SCHEMA, "ts": iso_ms(ts_ms), "ts_ms": int(ts_ms), "source": source,
          "entity": entity, "metric": metric, "value": v, "unit": unit}
    if status is not None:
        ev["status"] = status
    if seq is not None:
        ev["seq"] = int(seq)
    return ev


def validate_raw(ev) -> list[str]:
    """Return a list of problems (empty list = valid). Mirrors the Spark validation."""
    if not isinstance(ev, dict):
        return ["not an object"]
    problems = [f"missing {k}" for k in REQUIRED_RAW_FIELDS if ev.get(k) is None]
    if ev.get("schema") not in (None, RAW_SCHEMA):
        problems.append("wrong schema")
    v = ev.get("value")
    if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)):
        problems.append("value not a finite number")
    if ev.get("ts_ms") is not None and not isinstance(ev.get("ts_ms"), int):
        problems.append("ts_ms not an integer")
    return problems


def window_id(window_start_ms: int, size_s: int = 30, slide_s: int = 10) -> str:
    dt = datetime.fromtimestamp(window_start_ms / 1000.0, tz=timezone.utc)
    return f"w{size_s}s{slide_s}-{dt:%Y%m%dT%H%M%S}Z"


def feature_id(window_start_ms: int, source: str, entity: str, metric: str) -> str:
    """Stable identifier of one feature row. Same format as the Spark job
    (concat_ws('|', window_start_ms, source, entity, metric))."""
    return f"{int(window_start_ms)}|{source}|{entity}|{metric}"


def validate_feature(doc) -> list[str]:
    if not isinstance(doc, dict):
        return ["not an object"]
    problems = [f"missing {k}" for k in REQUIRED_FEATURE_FIELDS
                if k not in doc or (doc[k] is None and k not in ("std",))]
    if doc.get("schema") not in (None, FEATURE_SCHEMA):
        problems.append("wrong schema")
    if not problems:
        expected = feature_id(doc["window_start_ms"], doc["source"], doc["entity"], doc["metric"])
        if doc["feature_id"] != expected:
            problems.append("feature_id mismatch")
        if not (doc["min"] <= doc["avg"] <= doc["max"]):
            if not math.isclose(doc["min"], doc["max"]):
                problems.append("avg outside [min, max]")
        if doc["count"] < 1:
            problems.append("count < 1")
    return problems


def rate(prev: tuple[float, float] | None, cur_value: float, cur_t: float) -> float | None:
    """Per-second rate from a monotonically increasing counter.
    None on first sample, non-positive dt, or counter reset (no artificial zero)."""
    if prev is None:
        return None
    p_value, p_t = prev
    dt = cur_t - p_t
    if dt <= 0 or cur_value < p_value:
        return None
    return (cur_value - p_value) / dt
