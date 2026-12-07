import json
import math

import pytest

from cg import common as c


def test_make_event_schema_and_utc():
    ev = c.make_event(1796651740123, "hdfs", "namenode", "live_datanodes", 2, "count", seq=7)
    assert ev == {"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:40.123Z", "ts_ms": 1796651740123,
                  "source": "hdfs", "entity": "namenode", "metric": "live_datanodes", "value": 2.0,
                  "unit": "count", "seq": 7}
    assert c.validate_raw(ev) == []
    json.dumps(ev)  # serialisable


@pytest.mark.parametrize("bad", [None, float("nan"), float("inf"), "abc", object()])
def test_make_event_drops_missing_values_instead_of_zero(bad):
    assert c.make_event(0, "s", "e", "m", bad, "u") is None


def test_make_event_keeps_status():
    ev = c.make_event(0, "hdfs", "datanode2", "endpoint_up", 0, "bool", status=c.STATUS_UNAVAILABLE)
    assert ev["value"] == 0.0 and ev["status"] == "unavailable"


def test_status_classes_are_disjoint():
    assert not (c.SERVICE_DOWN_STATUSES & c.COLLECTION_FAILURE_STATUSES)


@pytest.mark.parametrize("ev,problem", [
    ({"schema": "x"}, "missing ts"),
    ({**c.make_event(0, "a", "b", "m", 1, "u"), "value": "1"}, "value not a finite number"),
    ({**c.make_event(0, "a", "b", "m", 1, "u"), "value": True}, "value not a finite number"),
    ({**c.make_event(0, "a", "b", "m", 1, "u"), "schema": "cg.metric.v0"}, "wrong schema"),
    ("not a dict", "not an object"),
])
def test_validate_raw_rejects(ev, problem):
    assert problem in c.validate_raw(ev)


def test_feature_id_is_stable_and_matches_spark_format():
    assert c.feature_id(1796651820000, "docker", "cg-spark-worker-1", "cpu_pct") == \
        "1796651820000|docker|cg-spark-worker-1|cpu_pct"
    assert c.feature_id(1796651820000.0, "a", "b", "c") == c.feature_id(1796651820000, "a", "b", "c")
    assert c.window_id(1796651820000) == "w30s10-20261207T135700Z"


def _feature(**over):
    f = {"schema": "cg.feature.v1", "feature_id": "1796651820000|hdfs|namenode|live_datanodes",
         "window_id": "w30s10-20261207T135700Z", "window_start": "2026-12-07T13:57:00.000Z",
         "window_end": "2026-12-07T13:57:30.000Z", "window_start_ms": 1796651820000, "source": "hdfs",
         "entity": "namenode", "metric": "live_datanodes", "unit": "count", "avg": 2.0, "min": 2.0,
         "max": 2.0, "std": None, "first": 2.0, "last": 2.0, "change": 0.0, "count": 1,
         "expected_count": 6, "completeness": 1 / 6}
    f.update(over)
    return f


def test_validate_feature_accepts_null_std_for_single_sample():
    assert c.validate_feature(_feature()) == []


def test_validate_feature_detects_id_mismatch_and_bad_stats():
    assert "feature_id mismatch" in c.validate_feature(_feature(feature_id="x"))
    assert "avg outside [min, max]" in c.validate_feature(_feature(avg=5.0, min=1.0, max=2.0))
    assert "missing avg" in c.validate_feature(_feature(avg=None))


def test_rate_never_invents_values():
    assert c.rate(None, 10, 5) is None                 # first sample
    assert c.rate((10, 5), 5, 10) is None              # counter reset
    assert c.rate((10, 5), 20, 5) is None              # dt = 0
    assert math.isclose(c.rate((10, 0), 60, 5), 10.0)
