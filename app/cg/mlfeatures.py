"""Feature schema for the Isolation Forest models (shared by training, evaluation and the live detector).

One observation = one 30 s window (window_start). Three subsystem models, each with a
compact feature set chosen by domain knowledge (not by looking at incident data):

  compute : Spark worker CPU, % of each worker's 2-CPU limit (avg and min: a sustained
            overload raises the minimum, normal Spark jobs are bursty)
  hdfs    : NameNode view of DataNode heartbeats, block redundancy, NameNode load and CPU
  kafka   : workload consumer lag, lag growth, consume-minus-produce rate gap, produce rate

Binary availability states (container up, live_datanodes, alive_workers, endpoint_up) are NOT
model inputs: they are constant during normal operation, so a tree can never split on them.
They are handled by the rules (cg.rules). Identifiers, timestamps, run ids and labels are never
features.

Isolation Forest splits each feature independently, so it is invariant to per-feature linear
scaling; mixing units inside a subsystem is therefore harmless. The StandardScaler is kept only
to express deviations as z-scores in alert explanations.
"""
from __future__ import annotations

import math

WORKLOAD_GROUP = "cg-workload-consumer/cg.workload.events"

# (source, entity, metric, statistic); derived features use source "derived".
FEATURES: dict[str, list[tuple[str, str, str, str]]] = {
    "compute": [
        ("docker", "cg-spark-worker-1", "cpu_limit_pct", "avg"),
        ("docker", "cg-spark-worker-1", "cpu_limit_pct", "min"),
        ("docker", "cg-spark-worker-2", "cpu_limit_pct", "avg"),
        ("docker", "cg-spark-worker-2", "cpu_limit_pct", "min"),
    ],
    "hdfs": [
        ("hdfs", "datanode1", "nn_last_contact_s", "max"),
        ("hdfs", "datanode2", "nn_last_contact_s", "max"),
        ("hdfs", "namenode", "under_replicated_blocks", "max"),
        ("hdfs", "namenode", "total_load", "avg"),
        ("docker", "cg-namenode", "cpu_pct", "avg"),
    ],
    "kafka": [
        ("kafka", WORKLOAD_GROUP, "lag", "max"),
        ("kafka", WORKLOAD_GROUP, "lag", "change"),
        ("derived", WORKLOAD_GROUP, "consume_minus_produce_rate", "avg"),
        ("kafka", WORKLOAD_GROUP, "produce_rate", "avg"),
    ],
}
SUBSYSTEMS = list(FEATURES)
MAX_MISSING_FRACTION = 0.5   # above this a subsystem is "not scored" for that window


def feature_name(f: tuple[str, str, str, str]) -> str:
    return "/".join(f)


def index_rows(rows) -> dict:
    """rows: iterable of feature docs of ONE window -> {(source, entity, metric): doc}."""
    return {(r["source"], r["entity"], r["metric"]): r for r in rows}


def _value(idx: dict, f) -> float | None:
    source, entity, metric, stat = f
    if source == "derived" and metric == "consume_minus_produce_rate":
        c, p = idx.get(("kafka", entity, "consume_rate")), idx.get(("kafka", entity, "produce_rate"))
        if c is None or p is None or c.get(stat) is None or p.get(stat) is None:
            return None
        return float(c[stat]) - float(p[stat])
    doc = idx.get((source, entity, metric))
    if doc is None or doc.get(stat) is None:
        return None
    v = float(doc[stat])
    return v if math.isfinite(v) else None


def raw_vector(idx: dict, subsystem: str) -> tuple[list[float | None], list[str]]:
    """Values in schema order (None = missing) and the names of missing features."""
    vals, missing = [], []
    for f in FEATURES[subsystem]:
        v = _value(idx, f)
        vals.append(v)
        if v is None:
            missing.append(feature_name(f))
    return vals, missing


def impute(vals: list[float | None], medians: list[float]) -> list[float]:
    """Missing -> training median. Callers must record which features were imputed."""
    return [m if v is None else v for v, m in zip(vals, medians)]
