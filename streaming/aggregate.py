"""ClusterGuard streaming aggregation: cg.metrics.raw -> cg.features.

Spark 3.5.5 Structured Streaming (Python 3.8 in the stock image - keep syntax 3.8-compatible).

- explicit schema + validation; invalid records are not dropped silently, they are counted
  as metric pipeline/cg-streaming/invalid_events (event time = Kafka timestamp)
- events whose timestamp is too far from the Kafka append time are invalid, so one bogus
  future timestamp cannot push the watermark forward and discard real data
- event-time sliding windows (30 s / 10 s) with a 15 s watermark, append mode:
  each (window, source, entity, metric) row is emitted exactly once by Spark, after
  watermark > window end. Delivery to Kafka is at-least-once; downstream dedup uses feature_id.
"""
import json
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F, types as T

RAW_SCHEMA = T.StructType([
    T.StructField("schema", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("source", T.StringType()),
    T.StructField("entity", T.StringType()),
    T.StructField("metric", T.StringType()),
    T.StructField("value", T.DoubleType()),
    T.StructField("unit", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("seq", T.LongType()),
])

WINDOW_S = int(os.environ.get("CG_WINDOW_S", "30"))
SLIDE_S = int(os.environ.get("CG_SLIDE_S", "10"))
WATERMARK_S = int(os.environ.get("CG_WATERMARK_S", "15"))
PERIOD_S = int(os.environ.get("CG_PERIOD_S", "5"))
MAX_FUTURE_S = int(os.environ.get("CG_MAX_FUTURE_S", "60"))
MAX_PAST_S = int(os.environ.get("CG_MAX_PAST_S", "3600"))


def parse(kafka_df, max_future_s=MAX_FUTURE_S, max_past_s=MAX_PAST_S):
    """kafka_df: columns value (binary or string) and timestamp (Kafka append time).
    Returns columns event_time, source, entity, metric, value, unit, valid."""
    j = kafka_df.select(F.col("value").cast("string").alias("json"), F.col("timestamp").alias("kafka_ts"))
    j = j.withColumn("e", F.from_json("json", RAW_SCHEMA))
    kafka_ms = F.col("kafka_ts").cast("double") * 1000
    e = lambda c: F.col("e." + c)  # noqa: E731
    valid = (
        F.col("e").isNotNull()
        & (e("schema") == F.lit("cg.metric.v1"))
        & e("ts_ms").isNotNull() & e("source").isNotNull() & e("entity").isNotNull()
        & e("metric").isNotNull() & e("unit").isNotNull()
        & e("value").isNotNull() & ~F.isnan(e("value"))
        & (e("ts_ms") <= kafka_ms + max_future_s * 1000)
        & (e("ts_ms") >= kafka_ms - max_past_s * 1000)
    )
    j = j.withColumn("valid", F.coalesce(valid, F.lit(False)))
    return j.select(
        F.when(F.col("valid"), (e("ts_ms") / 1000).cast("timestamp")).otherwise(F.col("kafka_ts")).alias("event_time"),
        F.when(F.col("valid"), e("source")).otherwise(F.lit("pipeline")).alias("source"),
        F.when(F.col("valid"), e("entity")).otherwise(F.lit("cg-streaming")).alias("entity"),
        F.when(F.col("valid"), e("metric")).otherwise(F.lit("invalid_events")).alias("metric"),
        F.when(F.col("valid"), e("value")).otherwise(F.lit(1.0)).alias("value"),
        F.when(F.col("valid"), e("unit")).otherwise(F.lit("count")).alias("unit"),
        F.col("valid"),
    )


def aggregate(parsed, window_s=WINDOW_S, slide_s=SLIDE_S, period_s=PERIOD_S, watermark_s=WATERMARK_S):
    """Sliding-window statistics per (source, entity, metric). Returns one row per feature
    with a single JSON string column `value` and the key `feature_id`."""
    g = (parsed.withWatermark("event_time", "%d seconds" % watermark_s)
         .groupBy(F.window("event_time", "%d seconds" % window_s, "%d seconds" % slide_s),
                  "source", "entity", "metric")
         .agg(F.avg("value").alias("avg"), F.min("value").alias("min"), F.max("value").alias("max"),
              F.stddev_samp("value").alias("std"), F.count(F.lit(1)).alias("count"),
              F.min_by("value", "event_time").alias("first"), F.max_by("value", "event_time").alias("last"),
              F.max("unit").alias("unit"), F.max("event_time").alias("last_event_time")))
    ws_ms = (F.col("window.start").cast("long") * 1000)
    iso = lambda c: F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")  # noqa: E731  (session TZ = UTC)
    expected = F.when(F.col("source") == "pipeline", F.lit(None).cast("int")).otherwise(F.lit(window_s // period_s))
    out = g.select(
        F.lit("cg.feature.v1").alias("schema"),
        F.concat_ws("|", ws_ms.cast("string"), "source", "entity", "metric").alias("feature_id"),
        F.concat(F.lit("w%ds%d-" % (window_s, slide_s)), F.date_format("window.start", "yyyyMMdd'T'HHmmss'Z'")).alias("window_id"),
        iso(F.col("window.start")).alias("window_start"),
        iso(F.col("window.end")).alias("window_end"),
        ws_ms.alias("window_start_ms"),
        "source", "entity", "metric", "unit", "avg", "min", "max", "std", "first", "last",
        (F.col("last") - F.col("first")).alias("change"),
        "count",
        expected.alias("expected_count"),
        (F.col("count") / expected).alias("completeness"),
        iso(F.col("last_event_time")).alias("last_event_ts"),
        iso(F.current_timestamp()).alias("processed_at"),
    )
    cols = [c for c in out.columns]
    return out.select(F.col("feature_id").alias("key"),
                      F.to_json(F.struct(*cols), {"ignoreNullFields": "false"}).alias("value"))


def main():
    bs = os.environ.get("CG_KAFKA_BOOTSTRAP", "kafka:29092")
    ckpt = os.environ.get("CG_CHECKPOINT", "/opt/cg/checkpoints/aggregate-v1")
    spark = (SparkSession.builder.appName("cg-streaming-aggregate")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bs)
           .option("subscribe", "cg.metrics.raw")
           .option("startingOffsets", "latest")        # only used on the very first start
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", "50000")   # bounded catch-up after downtime
           .load())
    features = aggregate(parse(raw))
    q = (features.writeStream.format("kafka")
         .option("kafka.bootstrap.servers", bs)
         .option("topic", "cg.features")
         .option("checkpointLocation", ckpt)
         .outputMode("append")
         .trigger(processingTime="%d seconds" % SLIDE_S)
         .queryName("cg_features")
         .start())
    print("cg-streaming started window=%ss slide=%ss watermark=%ss checkpoint=%s" % (WINDOW_S, SLIDE_S, WATERMARK_S, ckpt), flush=True)
    last_batch = -1
    while q.isActive:
        time.sleep(10)
        for p in q.recentProgress:
            if p.get("batchId", -1) <= last_batch:
                continue
            last_batch = p.get("batchId")
            so = (p.get("stateOperators") or [{}])[0]
            print("PROGRESS " + json.dumps({
                "batch": p.get("batchId"), "ts": p.get("timestamp"),
                "input_rows": p.get("numInputRows"),
                "output_rows": (p.get("sink") or {}).get("numOutputRows"),
                "watermark": (p.get("eventTime") or {}).get("watermark"),
                "max_event_time": (p.get("eventTime") or {}).get("max"),
                "trigger_ms": (p.get("durationMs") or {}).get("triggerExecution"),
                "state_rows": so.get("numRowsTotal"),
                "dropped_by_watermark": so.get("numRowsDroppedByWatermark"),
            }), flush=True)
    exc = q.exception()
    print("cg-streaming query stopped: %s" % exc, flush=True)
    sys.exit(1)


if __name__ == "__main__":
    main()
