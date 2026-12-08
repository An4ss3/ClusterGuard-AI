"""Rule-based baseline (R1-R7 on window features) and fast availability rules on raw events.

The thresholds come from EXPERIMENTAL_PROTOCOL.md §4 (set from domain knowledge). They may only be
changed on the calibration run; the frozen version is written to the model manifest.
"""
from __future__ import annotations

from cg.mlfeatures import WORKLOAD_GROUP

RULES_VERSION = "rules-v1.1"   # v1.1: R2/R6 thresholds adjusted on calib-03 (normal traffic) only

# Tunable parameters (frozen in the model manifest).
PARAMS = {
    "R2_min_consecutive": 2,        # under-replicated blocks > R2_threshold for N consecutive windows
    "R2_threshold": 5,              # calib-03: normal writes leave <= 2 blocks briefly under-replicated (v0 was 0)
    "R4_cpu_limit_pct": 85.0,       # Spark worker CPU (% of its limit), window average
    "R4_min_consecutive": 2,
    "R6_lag_max": 1000,
    "R6_rising_windows": 3,         # lag change > 0 in N consecutive windows ...
    "R6_rising_min_lag": 100,       # ... and lag max above this value (calib-03 normal max 42; v0 was 0)
}

SPARK_WORKERS = ("cg-spark-worker-1", "cg-spark-worker-2")

# Which subsystem a container belongs to (for alert grouping).
CONTAINER_SUBSYSTEM = {
    "cg-namenode": "hdfs", "cg-datanode1": "hdfs", "cg-datanode2": "hdfs", "cg-hdfs-workload": "hdfs",
    "cg-spark-master": "compute", "cg-spark-worker-1": "compute", "cg-spark-worker-2": "compute",
    "cg-spark-workload": "compute",
    "cg-kafka": "kafka", "cg-zookeeper": "kafka", "cg-kafka-producer": "kafka", "cg-kafka-consumer": "kafka",
    "cg-resourcemanager": "yarn", "cg-nodemanager": "yarn",
}
# Monitoring components: their failure is reported as subsystem "monitoring".
MONITORING = {"cg-collector", "cg-docker-proxy", "cg-streaming", "cg-writer", "cg-detector", "cg-mongodb"}

RULE_INFO = {
    "R1": ("hdfs", "critical", "datanode_down",
           "A DataNode is not live in the NameNode view. Check the DataNode container/process "
           "(docker ps, DataNode logs); data is still readable while replication >= 1."),
    "R2": ("hdfs", "warning", "replication",
           "Blocks are under-replicated. HDFS re-replicates automatically once enough DataNodes are live; "
           "check DataNode liveness and disk capacity."),
    "R3": (None, "critical", "container_down",
           "A ClusterGuard container is not running. Inspect `docker compose ps` and the container logs, "
           "then restart it."),
    "R4": ("compute", "warning", "cpu_overload",
           "A Spark worker is saturating its CPU limit. Look for runaway processes or oversized tasks on that "
           "worker; Spark tasks on it will slow down."),
    "R5": ("compute", "critical", "spark_worker_lost",
           "Fewer Spark workers are registered than expected. Check the worker containers and the master UI."),
    "R6": ("kafka", "warning", "kafka_lag",
           "The workload consumer is falling behind the producer. Check consumer health and processing time; "
           "lag drains automatically once consumption recovers."),
    "R7": ("yarn", "warning", "yarn_node",
           "YARN reports lost or unhealthy NodeManagers. Check the NodeManager container and disk health."),
}


def _get(idx, source, entity, metric, stat):
    d = idx.get((source, entity, metric))
    return None if d is None else d.get(stat)


def evaluate_window(idx: dict, history: list[dict], params: dict = PARAMS) -> list[dict]:
    """Rules on one window.

    idx     : {(source, entity, metric): feature doc} for this window
    history : previous windows' rule state, most recent last (list of dicts produced by
              `window_state`), used by the consecutive-window conditions.
    Returns a list of hits {rule, subsystem, severity, type, target, evidence}.
    """
    hits = []

    def hit(rule, target, evidence, subsystem=None):
        sub, sev, typ, _ = RULE_INFO[rule]
        hits.append({"rule": rule, "subsystem": subsystem or sub, "severity": sev, "type": typ,
                     "target": target, "evidence": evidence})

    live = _get(idx, "hdfs", "namenode", "live_datanodes", "min")
    dead = _get(idx, "hdfs", "namenode", "dead_datanodes", "max")
    if (live is not None and live < 2) or (dead is not None and dead > 0):
        hit("R1", "namenode", {"live_datanodes.min": live, "dead_datanodes.max": dead})

    st = window_state(idx, params)
    seq = history[-(params["R2_min_consecutive"] - 1):] + [st] if params["R2_min_consecutive"] > 1 else [st]
    if len(seq) >= params["R2_min_consecutive"] and all(s.get("ur") for s in seq):
        hit("R2", "namenode", {"under_replicated_blocks.max": _get(idx, "hdfs", "namenode", "under_replicated_blocks", "max"),
                               "consecutive_windows": params["R2_min_consecutive"]})

    for (source, entity, metric), d in idx.items():
        if source == "docker" and metric == "up" and d.get("min") == 0:
            hit("R3", entity, {"up.min": 0}, subsystem=CONTAINER_SUBSYSTEM.get(entity, "monitoring" if entity in MONITORING else "platform"))

    for w in SPARK_WORKERS:
        seq = history[-(params["R4_min_consecutive"] - 1):] + [st] if params["R4_min_consecutive"] > 1 else [st]
        if len(seq) >= params["R4_min_consecutive"] and all(s.get("cpu", {}).get(w) for s in seq):
            hit("R4", w, {"cpu_limit_pct.avg": _get(idx, "docker", w, "cpu_limit_pct", "avg"),
                          "consecutive_windows": params["R4_min_consecutive"]})

    aw = _get(idx, "spark", "spark-master", "alive_workers", "min")
    if aw is not None and aw < 2:
        hit("R5", "spark-master", {"alive_workers.min": aw})

    lag_max = _get(idx, "kafka", WORKLOAD_GROUP, "lag", "max")
    n = params["R6_rising_windows"]
    seq = history[-(n - 1):] + [st]
    rising = len(seq) >= n and all(s.get("lag_rising") for s in seq)
    if (lag_max is not None and lag_max > params["R6_lag_max"]) or rising:
        hit("R6", WORKLOAD_GROUP, {"lag.max": lag_max, "rising_windows": n if rising else 0})

    lost = _get(idx, "yarn", "resourcemanager", "lost_nodes", "max")
    unh = _get(idx, "yarn", "resourcemanager", "unhealthy_nodes", "max")
    if (lost is not None and lost > 0) or (unh is not None and unh > 0):
        hit("R7", "resourcemanager", {"lost_nodes.max": lost, "unhealthy_nodes.max": unh})
    return hits


def window_state(idx: dict, params: dict = PARAMS) -> dict:
    """Compact per-window state used by the consecutive-window conditions."""
    ur = _get(idx, "hdfs", "namenode", "under_replicated_blocks", "max")
    lag_max = _get(idx, "kafka", WORKLOAD_GROUP, "lag", "max")
    lag_change = _get(idx, "kafka", WORKLOAD_GROUP, "lag", "change")
    return {
        "ur": ur is not None and ur > params["R2_threshold"],
        "cpu": {w: (_get(idx, "docker", w, "cpu_limit_pct", "avg") or 0) > params["R4_cpu_limit_pct"] for w in SPARK_WORKERS},
        "lag_rising": lag_change is not None and lag_change > 0 and lag_max is not None and lag_max > params["R6_rising_min_lag"],
    }


# ------------------------------------------------------------------ fast rules on raw events
FAST_ENDPOINTS = {"namenode", "datanode1", "datanode2", "spark-master", "spark-worker-1", "spark-worker-2",
                  "resourcemanager", "broker-1"}
ENDPOINT_SUBSYSTEM = {"namenode": "hdfs", "datanode1": "hdfs", "datanode2": "hdfs", "spark-master": "compute",
                      "spark-worker-1": "compute", "spark-worker-2": "compute", "resourcemanager": "yarn",
                      "broker-1": "kafka"}


class FastRules:
    """Availability rules evaluated on each raw cg.metric.v1 event (no window wait).

    F-R3 container up == 0                      (immediate)
    F-R1 hdfs live_datanodes < 2                (immediate)
    F-R5 spark alive_workers < 2                (immediate)
    F-EP endpoint_up == 0 with status unavailable/timeout for 2 consecutive cycles
    Returns (key, hit) pairs; key identifies the condition, hit=None means the condition cleared.
    """

    def __init__(self):
        self.ep_down: dict[str, int] = {}

    def process(self, ev: dict):
        s, e, m, v = ev.get("source"), ev.get("entity"), ev.get("metric"), ev.get("value")
        if s == "docker" and m == "up":
            sub = CONTAINER_SUBSYSTEM.get(e, "monitoring" if e in MONITORING else "platform")
            return ("F-R3", e), ({"rule": "R3", "fast": True, "subsystem": sub, "severity": "critical",
                                  "type": "container_down", "target": e, "evidence": {"up": v}} if v == 0 else None)
        if s == "hdfs" and e == "namenode" and m == "live_datanodes":
            return ("F-R1", e), ({"rule": "R1", "fast": True, "subsystem": "hdfs", "severity": "critical",
                                  "type": "datanode_down", "target": e, "evidence": {"live_datanodes": v}} if v < 2 else None)
        if s == "spark" and e == "spark-master" and m == "alive_workers":
            return ("F-R5", e), ({"rule": "R5", "fast": True, "subsystem": "compute", "severity": "critical",
                                  "type": "spark_worker_lost", "target": e, "evidence": {"alive_workers": v}} if v < 2 else None)
        if m == "endpoint_up" and e in FAST_ENDPOINTS:
            if v == 0 and ev.get("status") in ("unavailable", "timeout"):
                self.ep_down[e] = self.ep_down.get(e, 0) + 1
            else:
                self.ep_down[e] = 0
            down = self.ep_down[e] >= 2
            return ("F-EP", e), ({"rule": "EP", "fast": True, "subsystem": ENDPOINT_SUBSYSTEM[e], "severity": "critical",
                                  "type": "service_unreachable", "target": e,
                                  "evidence": {"endpoint_up": v, "status": ev.get("status"),
                                               "consecutive_cycles": self.ep_down[e]}} if down else None)
        return None, None


RECOMMENDATION = {k: v[3] for k, v in RULE_INFO.items()}
RECOMMENDATION["EP"] = ("A monitored service stopped answering its monitoring endpoint. Check whether the process is "
                        "running and reachable on the cluster network.")
