import json
from datetime import datetime, timezone

import pytest

from cg import kafka_workload as kw
from cg import writer as w
from cg.common import feature_id


def write(tmp_path, obj):
    p = tmp_path / "ctl.json"
    p.write_text(obj if isinstance(obj, str) else json.dumps(obj))
    return str(p)


def test_control_missing_file_is_normal(tmp_path):
    assert kw.read_control(str(tmp_path / "none.json"))["mode"] == "normal"


def test_control_slow_until_expiry(tmp_path):
    p = write(tmp_path, {"mode": "slow", "delay_ms": 200, "expires_at_ms": 10_000})
    assert kw.read_control(p, now_ms=5_000)["delay_ms"] == 200
    assert kw.read_control(p, now_ms=10_000)["mode"] == "normal"


def test_control_hard_cap_and_clamping(tmp_path):
    p = write(tmp_path, {"mode": "pause", "delay_ms": 99999, "expires_at_ms": 10**13})
    started = {}
    assert kw.read_control(p, now_ms=0, max_incident_s=300, started=started)["mode"] == "pause"
    assert kw.read_control(p, now_ms=301_000, max_incident_s=300, started=started)["mode"] == "normal"
    p2 = write(tmp_path, {"mode": "slow", "delay_ms": 99999, "expires_at_ms": 10**13})
    assert kw.read_control(p2, now_ms=0)["delay_ms"] == 5000


@pytest.mark.parametrize("content", ["{not json", json.dumps({"mode": "explode", "expires_at_ms": 10**13}),
                                     json.dumps({"mode": "slow"})])
def test_control_invalid_is_normal(tmp_path, content):
    assert kw.read_control(write(tmp_path, content), now_ms=0)["mode"] == "normal"


def test_target_rate_bounds():
    assert kw.target_rate(0, 20, 0.3, 900, 1.0) == 20
    assert abs(kw.target_rate(225, 20, 0.3, 900, 1.0) - 26) < 1e-9
    assert kw.target_rate(0, 20, 0.3, 900, 0.01) == 0.5


FEATURE = {"schema": "cg.feature.v1", "feature_id": "1796651820000|hdfs|namenode|live_datanodes",
           "window_id": "w30s10-20261207T135700Z", "window_start": "2026-12-07T13:57:00.000Z",
           "window_end": "2026-12-07T13:57:30.000Z", "window_start_ms": 1796651820000, "source": "hdfs",
           "entity": "namenode", "metric": "live_datanodes", "unit": "count", "avg": 2.0, "min": 2.0,
           "max": 2.0, "std": 0.0, "first": 2.0, "last": 2.0, "change": 0.0, "count": 6,
           "expected_count": 6, "completeness": 1.0, "last_event_ts": "2026-12-07T13:57:25.000Z",
           "processed_at": "2026-12-07T13:58:00.006Z"}


def test_feature_to_doc_id_is_deterministic_and_typed():
    now = datetime(2026, 12, 7, tzinfo=timezone.utc)
    id1, d1 = w.feature_to_doc(FEATURE, 0, 10, now)
    id2, d2 = w.feature_to_doc(dict(FEATURE), 0, 99, now)   # re-delivery at another offset
    assert id1 == id2 == feature_id(1796651820000, "hdfs", "namenode", "live_datanodes")
    assert d1["window_start"] == datetime(2026, 12, 7, 13, 57, tzinfo=timezone.utc)
    assert d1["unit"] == "count" and d1["quality"] == {"complete": True, "std_defined": True}
    assert (d2["window_end"] - d2["window_start"]).total_seconds() == 30


def test_raw_to_doc_timeseries_shape():
    ev = {"schema": "cg.metric.v1", "ts": "2026-12-07T13:55:40.000Z", "ts_ms": 1796651740000, "source": "hdfs",
          "entity": "datanode2", "metric": "endpoint_up", "value": 0.0, "unit": "bool", "status": "unavailable", "seq": 3}
    d = w.raw_to_doc(ev)
    assert d["meta"] == {"source": "hdfs", "entity": "datanode2", "metric": "endpoint_up", "unit": "bool"}
    assert d["ts"] == datetime(2026, 12, 7, 13, 55, 40, tzinfo=timezone.utc)
    assert d["status"] == "unavailable" and d["value"] == 0.0
