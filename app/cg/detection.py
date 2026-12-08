"""Detection core shared by the live detector service and the offline evaluation.

Inputs, in time order:
  process_window(window_start, idx, available_at)  one complete feature window (from cg.features)
  process_fast(event, available_at)                one raw cg.metric.v1 event (from cg.metrics.raw)

Outputs: a window document and incident events. One incident per subsystem (compute, hdfs, kafka,
yarn, monitoring, platform) collects every signal of that subsystem while it is open:
  rule signals : R1-R7 on windows, fast availability rules on raw events
  ML signal    : subsystem score > threshold in 2 consecutive windows
`detected_by` is "rule", "ml" or "both". An incident resolves after 2 consecutive windows without
any window signal for its subsystem and with no active fast condition.

The anomaly score is the Isolation Forest score (higher = more anomalous). It is NOT a probability.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from cg import rules
from cg.mlfeatures import SUBSYSTEMS, raw_vector
from cg.mlmodel import explain

SEVERITY_ORDER = {"info": 0, "warning": 1, "critical": 2}
ML_STREAK = 2
FAST_EXPIRE_S = 60      # a fast condition whose entity stops reporting (container removed) is dropped
CLEAR_WINDOWS = 2

ML_CAUSE = {
    "compute": "Unusual Spark worker CPU profile (outside the range learned from normal traffic)",
    "hdfs": "Unusual HDFS behaviour (DataNode heartbeat age, block redundancy or NameNode load)",
    "kafka": "Unusual Kafka workload flow (consumer lag or consume/produce balance)",
}
ML_RECOMMENDATION = {
    "compute": "Compare the CPU of both Spark workers; look for processes outside Spark on the busier worker.",
    "hdfs": "Check DataNode liveness in the NameNode UI (:9870) and the HDFS workload logs.",
    "kafka": "Check the consumer group lag (kafka-consumer-groups --describe) and the consumer logs.",
}


def _iso(t):
    return t.isoformat() if isinstance(t, datetime) else t


class DetectorCore:
    def __init__(self, models: dict, model_version: str, rule_params: dict | None = None):
        self.models = models
        self.model_version = model_version
        self.rule_params = rule_params or rules.PARAMS
        self.hist: list[dict] = []
        self.streak = {s: 0 for s in SUBSYSTEMS}
        self.quiet: dict[str, int] = {}
        self.incidents: dict[str, dict] = {}      # open incident per subsystem
        self.fast = rules.FastRules()
        self.fast_active: dict[tuple, dict] = {}
        self.closed: list[dict] = []
        self.signal_log: list[dict] = []          # every signal (used by the offline evaluation)

    # ------------------------------------------------------------ incidents
    def _signal(self, sub: str, method: str, at: datetime, evidence_ts, hit: dict | None = None, ml: dict | None = None):
        self.signal_log.append({"at": at, "subsystem": sub, "method": method,
                                "rule": (hit["rule"] + ("-fast" if hit.get("fast") else "")) if hit else None})
        inc = self.incidents.get(sub)
        event = "update"
        if inc is None:
            start_ms = int(evidence_ts.timestamp() * 1000)
            inc = {"_id": f"{sub}|{start_ms}", "subsystem": sub, "status": "open", "start": evidence_ts, "detected_at": at,
                   "detected_by": [], "first_rule_at": None, "first_ml_at": None, "first_fast_at": None,
                   "rules": [], "types": [], "targets": [], "severity": "info", "window_count": 0,
                   "ml": {"model_version": self.model_version, "max_score": None, "threshold": None, "top_features": []},
                   "observed": {}, "last_signal_at": at, "resolved_at": None}
            self.incidents[sub] = inc
            event = "open"
        inc["last_signal_at"] = at
        self.quiet[sub] = 0
        if method == "rule":
            if inc["first_rule_at"] is None:
                inc["first_rule_at"] = at
            if hit.get("fast") and inc["first_fast_at"] is None:
                inc["first_fast_at"] = at
            for k, v in (("rules", hit["rule"] + ("-fast" if hit.get("fast") else "")), ("types", hit["type"]), ("targets", hit["target"])):
                if v not in inc[k]:
                    inc[k].append(v)
            if SEVERITY_ORDER[hit["severity"]] > SEVERITY_ORDER[inc["severity"]]:
                inc["severity"] = hit["severity"]
            inc["observed"].update({f"{hit['rule']}:{k}": v for k, v in hit["evidence"].items()})
        else:
            if inc["first_ml_at"] is None:
                inc["first_ml_at"] = at
            if SEVERITY_ORDER["warning"] > SEVERITY_ORDER[inc["severity"]]:
                inc["severity"] = "warning"
            if inc["ml"]["max_score"] is None or ml["score"] > inc["ml"]["max_score"]:
                inc["ml"].update({"max_score": ml["score"], "threshold": ml["threshold"], "top_features": ml["top"]})
        if method not in inc["detected_by"]:
            inc["detected_by"].append(method)
        self._describe(inc)
        return (event, inc)

    def _describe(self, inc: dict):
        methods = set(inc["detected_by"])
        inc["method"] = "both" if methods == {"rule", "ml"} else next(iter(methods))
        rule_ids = [r.split("-")[0] for r in inc["rules"]]
        main = None
        for rid in ("R1", "R5", "R3", "EP", "R2", "R4", "R6", "R7"):
            if rid in rule_ids:
                main = rid
                break
        if main:
            info = rules.RULE_INFO.get(main)
            inc["probable_cause"] = (f"{info[2]} ({', '.join(inc['targets'])})" if info else
                                     f"service_unreachable ({', '.join(inc['targets'])})")
            inc["recommendation"] = rules.RECOMMENDATION[main]
        else:
            top = inc["ml"]["top_features"]
            inc["probable_cause"] = ML_CAUSE.get(inc["subsystem"], "Unusual metrics") + (
                f"; most deviating: {top[0]['feature']} (z={top[0]['z']})" if top else "")
            inc["recommendation"] = ML_RECOMMENDATION.get(inc["subsystem"], "Inspect the subsystem metrics.")

    def _maybe_resolve(self, sub: str, at: datetime):
        inc = self.incidents.get(sub)
        if inc is None:
            return None
        if any(h["subsystem"] == sub for h in self.fast_active.values()):
            return None
        self.quiet[sub] = self.quiet.get(sub, 0) + 1
        if self.quiet[sub] >= CLEAR_WINDOWS:
            inc["status"] = "resolved"
            inc["resolved_at"] = at
            del self.incidents[sub]
            self.closed.append(inc)
            return ("resolve", inc)
        return None

    # ------------------------------------------------------------ inputs
    def process_window(self, window_start: datetime, idx: dict, available_at: datetime):
        for key, h in list(self.fast_active.items()):
            if (available_at - h["_seen"]).total_seconds() > FAST_EXPIRE_S:
                del self.fast_active[key]
        hits = rules.evaluate_window(idx, self.hist, self.rule_params)
        self.hist = (self.hist + [rules.window_state(idx, self.rule_params)])[-5:]
        ml_out, events, signalled = {}, [], set()
        for sub, m in self.models.items():
            vals, missing = raw_vector(idx, sub)
            r = m.score_one(vals)
            anomalous = bool(r["anomaly"])
            self.streak[sub] = self.streak[sub] + 1 if anomalous else 0
            ml_out[sub] = {"score": r["score"], "threshold": m.threshold, "anomaly": r["anomaly"],
                           "streak": self.streak[sub], "missing": missing, "top": explain(r["z"]) if r["score"] is not None else []}
            if self.streak[sub] >= ML_STREAK:
                events.append(self._signal(sub, "ml", available_at, window_start, ml=ml_out[sub]))
                signalled.add(sub)
        for h in hits:
            events.append(self._signal(h["subsystem"], "rule", available_at, window_start, hit=h))
            signalled.add(h["subsystem"])
        for inc in self.incidents.values():
            if inc["subsystem"] in signalled:
                inc["window_count"] += 1
        for sub in list(self.incidents):
            if sub not in signalled:
                ev = self._maybe_resolve(sub, available_at)
                if ev:
                    events.append(ev)
        doc = {"_id": _iso(window_start), "window_start": window_start, "window_end": window_start + timedelta(seconds=30),
               "available_at": available_at, "model_version": self.model_version, "rules_version": rules.RULES_VERSION,
               "rules": hits, "rule_anomaly": bool(hits), "ml": ml_out,
               "ml_anomaly": any(v["anomaly"] for v in ml_out.values() if v["anomaly"] is not None),
               "ml_alert": sorted(s for s in ml_out if ml_out[s]["streak"] >= ML_STREAK)}
        return doc, events

    def process_fast(self, ev: dict, available_at: datetime, event_ts: datetime):
        key, hit = self.fast.process(ev)
        if key is None:
            return []
        if hit is not None:
            self.fast_active[key] = {**hit, "_seen": available_at}
            return [self._signal(hit["subsystem"], "rule", available_at, event_ts, hit=hit)]
        self.fast_active.pop(key, None)
        return []

    def restore_open(self, incidents: list[dict]):
        """Reload open incidents after a restart (prevents duplicate incidents)."""
        for inc in incidents:
            self.incidents[inc["subsystem"]] = inc
            self.quiet[inc["subsystem"]] = 0
