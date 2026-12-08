from datetime import datetime, timedelta, timezone

import numpy as np

from cg import rules
from cg.detection import DetectorCore
from cg.mlfeatures import FEATURES, WORKLOAD_GROUP, impute, raw_vector
from cg.mlmodel import SubsystemModel, choose_threshold

T0 = datetime(2026, 12, 8, tzinfo=timezone.utc)


def doc(source, entity, metric, **stats):
    base = {"source": source, "entity": entity, "metric": metric, "avg": 0.0, "min": 0.0, "max": 0.0, "change": 0.0}
    base.update(stats)
    return base


def normal_idx(cpu=2.0, lag=10.0, live=2):
    rows = [doc("docker", w, "cpu_limit_pct", avg=cpu, min=cpu / 10, max=cpu * 3) for w in rules.SPARK_WORKERS]
    rows += [doc("hdfs", "datanode1", "nn_last_contact_s", max=2.0), doc("hdfs", "datanode2", "nn_last_contact_s", max=2.0),
             doc("hdfs", "namenode", "under_replicated_blocks", max=0.0), doc("hdfs", "namenode", "total_load", avg=0.1),
             doc("docker", "cg-namenode", "cpu_pct", avg=1.5), doc("hdfs", "namenode", "live_datanodes", min=live, max=2),
             doc("hdfs", "namenode", "dead_datanodes", max=2 - live),
             doc("kafka", WORKLOAD_GROUP, "lag", max=lag, change=0.0), doc("kafka", WORKLOAD_GROUP, "consume_rate", avg=20.0),
             doc("kafka", WORKLOAD_GROUP, "produce_rate", avg=20.0), doc("spark", "spark-master", "alive_workers", min=2)]
    return {(r["source"], r["entity"], r["metric"]): r for r in rows}


def test_raw_vector_order_missing_and_derived():
    idx = normal_idx()
    vals, missing = raw_vector(idx, "kafka")
    assert len(vals) == len(FEATURES["kafka"]) and missing == []
    assert vals[2] == 0.0                         # consume - produce
    del idx[("kafka", WORKLOAD_GROUP, "consume_rate")]
    vals, missing = raw_vector(idx, "kafka")
    assert vals[2] is None and missing == [f"derived/{WORKLOAD_GROUP}/consume_minus_produce_rate/avg"]
    assert impute(vals, [1, 2, 3, 4])[2] == 3


def test_no_identifier_or_availability_feature():
    names = [f for sub in FEATURES.values() for f in sub]
    assert not any(m in ("up", "endpoint_up", "live_datanodes", "alive_workers") for _, _, m, _ in names)
    assert not any(s in ("window_start", "feature_id", "run_id") for f in names for s in f)


def test_choose_threshold_fpr():
    s = np.arange(100, dtype=float) / 100          # 0.00 .. 0.99
    tau, d = choose_threshold(s, 0.01)
    assert tau == 0.98 and d["allowed_exceedances"] == 1 and d["observed_calib_fpr"] == 0.01
    tau0, _ = choose_threshold(s, 0.0)
    assert tau0 == 0.99 and (s > tau0).sum() == 0


def _models(rng):
    ms = {}
    for sub in FEATURES:
        X = np.array([[v for v in raw_vector(normal_idx(cpu=rng.uniform(1, 5), lag=rng.uniform(0, 40)), sub)[0]]
                      for _ in range(200)])
        X = X + rng.normal(0, 0.05, X.shape)
        m = SubsystemModel(sub).fit(X)
        m.threshold = choose_threshold(m.score_matrix(X), 0.01)[0]
        ms[sub] = m
    return ms


def test_score_direction_and_missing_policy():
    rng = np.random.default_rng(0)
    m = _models(rng)["compute"]
    normal = m.score_one(raw_vector(normal_idx(cpu=3), "compute")[0])
    over = m.score_one(raw_vector(normal_idx(cpu=99), "compute")[0])
    assert over["score"] > normal["score"] and over["anomaly"] is True
    assert m.score_one([None, None, None, 1.0])["score"] is None      # > 50 % missing -> not scored


def test_rules_r1_r4_r6():
    hits = rules.evaluate_window(normal_idx(live=1), [])
    assert {h["rule"] for h in hits} == {"R1"}
    hist = [rules.window_state(normal_idx(cpu=95))]
    assert any(h["rule"] == "R4" for h in rules.evaluate_window(normal_idx(cpu=95), hist))
    assert not any(h["rule"] == "R4" for h in rules.evaluate_window(normal_idx(cpu=95), []))   # needs 2 windows
    assert any(h["rule"] == "R6" for h in rules.evaluate_window(normal_idx(lag=5000), []))
    assert rules.evaluate_window(normal_idx(), []) == []


def test_fast_rules():
    f = rules.FastRules()
    k, h = f.process({"source": "docker", "entity": "cg-datanode2", "metric": "up", "value": 0.0})
    assert h["subsystem"] == "hdfs" and h["type"] == "container_down"
    ev = {"source": "hdfs", "entity": "datanode2", "metric": "endpoint_up", "value": 0.0, "status": "unavailable"}
    assert f.process(ev)[1] is None and f.process(ev)[1]["type"] == "service_unreachable"   # 2 cycles
    assert f.process({**ev, "value": 1.0, "status": "ok"})[1] is None


def test_core_incident_open_both_and_resolve():
    core = DetectorCore(_models(np.random.default_rng(1)), "test")
    events = core.process_fast({"source": "docker", "entity": "cg-datanode2", "metric": "up", "value": 0.0}, T0, T0)
    assert events[0][0] == "open" and core.incidents["hdfs"]["method"] == "rule"
    core.process_fast({"source": "docker", "entity": "cg-datanode2", "metric": "up", "value": 1.0}, T0, T0)
    resolved = []
    for i in range(2):
        _, ev = core.process_window(T0 + timedelta(seconds=10 * i), normal_idx(cpu=99), T0 + timedelta(seconds=40 + 10 * i))
        resolved += [e for e in ev if e[0] == "resolve"]   # hdfs resolves here: 2 windows without hdfs signal
    inc = core.incidents["compute"]                                       # 2 consecutive anomalous windows
    assert inc["first_ml_at"] is not None and "R4" in inc["rules"] and inc["method"] == "both"   # R4 also fires at 99 %
    for i in range(2, 6):
        _, ev = core.process_window(T0 + timedelta(seconds=10 * i), normal_idx(), T0 + timedelta(seconds=40 + 10 * i))
        resolved += [e for e in ev if e[0] == "resolve"]
    assert {e[1]["subsystem"] for e in resolved} == {"hdfs", "compute"} and not core.incidents
    ids = [i["_id"] for i in core.closed]
    assert len(ids) == len(set(ids))


def test_fast_condition_expires_when_entity_disappears():
    core = DetectorCore(_models(np.random.default_rng(2)), "test")
    core.process_fast({"source": "docker", "entity": "0123456789ab_cg-x", "metric": "up", "value": 0.0}, T0, T0)
    assert "platform" in core.incidents
    for i in range(1, 12):    # entity never reports again
        core.process_window(T0 + timedelta(seconds=10 * i), normal_idx(), T0 + timedelta(seconds=10 * i))
    assert "platform" not in core.incidents and not core.fast_active


def test_collector_skips_compose_temporary_names():
    from cg.collector import TEMP_NAME
    assert TEMP_NAME.match("098ed6f63708_cg-dashboard") and not TEMP_NAME.match("cg-dashboard")
