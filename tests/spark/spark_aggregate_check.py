"""Spark batch test of the streaming parse/aggregate functions (no pytest in the Spark image).

docker exec cg-streaming /opt/spark/bin/spark-submit --master local[1] \
    --conf spark.ui.enabled=false /opt/cg/tests/spark_aggregate_check.py
"""
import json
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/opt/cg/streaming")
from pyspark.sql import SparkSession  # noqa: E402

import aggregate as agg  # noqa: E402

spark = (SparkSession.builder.master("local[1]").appName("test-aggregate")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

T0 = 1796651820000  # 2026-12-07T13:57:00Z, aligned on 30 s and 10 s


def ev(ts_ms, value, metric="cpu_pct", **over):
    e = {"schema": "cg.metric.v1", "ts": "", "ts_ms": ts_ms, "source": "docker", "entity": "w1",
         "metric": metric, "value": value, "unit": "percent_core"}
    e.update(over)
    return json.dumps(e)


def kts(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


rows = [(ev(T0 + i * 5000, v), kts(T0 + i * 5000 + 100)) for i, v in enumerate([10, 20, 30, 40, 50, 60])]
rows += [
    ("{not json", kts(T0 + 1000)),                                            # malformed
    (ev(T0 + 2000, "high"), kts(T0 + 2000)),                                  # wrong type
    (ev(T0 + 3000, 5, schema="cg.metric.v0"), kts(T0 + 3000)),                # wrong schema
    (ev(T0 + 4000, None), kts(T0 + 4000)),                                    # missing value
    (ev(T0 + 10 ** 9, 5), kts(T0 + 4000)),                                    # far-future timestamp
    (ev(T0 + 7000, 1, metric="up", unit="bool"), kts(T0 + 7000)),             # single sample
]
df = spark.createDataFrame(rows, "value string, timestamp timestamp")

parsed = agg.parse(df)
n_valid = parsed.filter("valid").count()
assert n_valid == 7, n_valid
assert parsed.filter("not valid").count() == 5

out = [json.loads(r.value) for r in agg.aggregate(parsed).collect()]
by = {(f["window_start_ms"], f["entity"], f["metric"]): f for f in out}

w = by[(T0, "w1", "cpu_pct")]                      # window [T0, T0+30s) has all 6 samples
assert w["count"] == 6 and w["expected_count"] == 6 and w["completeness"] == 1.0
assert w["avg"] == 35.0 and w["min"] == 10.0 and w["max"] == 60.0
assert abs(w["std"] - 18.708286933869708) < 1e-9
assert w["first"] == 10.0 and w["last"] == 60.0 and w["change"] == 50.0
assert w["feature_id"] == "%d|docker|w1|cpu_pct" % T0
assert w["window_id"] == "w30s10-20261207T135700Z"
assert w["window_start"] == "2026-12-07T13:57:00.000Z" and w["window_end"] == "2026-12-07T13:57:30.000Z"

w2 = by[(T0 + 10000, "w1", "cpu_pct")]             # sliding window [T0+10, T0+40): samples 30..60
assert w2["count"] == 4 and w2["first"] == 30.0 and abs(w2["completeness"] - 4 / 6) < 1e-9

single = by[(T0, "w1", "up")]
assert single["count"] == 1 and single["std"] is None and "std" in single   # null kept, not 0

inv = [f for f in out if f["metric"] == "invalid_events" and f["window_start_ms"] == T0]
assert inv and inv[0]["count"] == 5 and inv[0]["source"] == "pipeline" and inv[0]["expected_count"] is None

print("SPARK_AGGREGATE_TESTS_PASSED features=%d valid=%d invalid=5" % (len(out), n_valid))
spark.stop()
