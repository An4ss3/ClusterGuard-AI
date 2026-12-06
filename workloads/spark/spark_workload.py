"""Reproducible Spark workload for ClusterGuard AI.

Long-running application on the standalone cluster. Every WORKLOAD_INTERVAL_S it
generates a deterministic synthetic "sales" dataset, aggregates it with Spark SQL
and writes Parquet to HDFS (replication 2). Old runs are pruned.
"""
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

INTERVAL = int(os.environ.get("WORKLOAD_INTERVAL_S", "60"))
ROWS = int(os.environ.get("WORKLOAD_ROWS", "300000"))
KEEP = int(os.environ.get("WORKLOAD_KEEP_RUNS", "5"))
BASE = "hdfs://namenode:9000/clusterguard/workload/spark"


def log(msg):
    print(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} spark-workload {msg}", flush=True)


def prune(spark):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(BASE)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return
    runs = sorted(s.getPath().getName() for s in fs.listStatus(path) if s.isDirectory())
    for name in runs[:-KEEP]:
        fs.delete(jvm.org.apache.hadoop.fs.Path(f"{BASE}/{name}"), True)


def run_once(spark, i):
    t0 = time.time()
    df = (spark.range(ROWS)
          .withColumn("store", (F.col("id") % 50).cast("int"))
          .withColumn("product", (F.col("id") * 7 % 1000).cast("int"))
          .withColumn("amount", F.round(F.rand(seed=i) * 100, 2)))
    agg = (df.groupBy("store")
             .agg(F.count("*").alias("n"), F.sum("amount").alias("revenue"),
                  F.approx_count_distinct("product").alias("products")))
    # timestamped names keep retention correct across container restarts
    out = f"{BASE}/run_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    agg.write.mode("overwrite").parquet(out)
    n = spark.read.parquet(out).count()
    prune(spark)
    log(f"iter={i} rows={ROWS} groups={n} out={out} sec={time.time() - t0:.1f}")


def main():
    spark = SparkSession.builder.appName("cg-spark-workload").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log(f"started interval={INTERVAL}s rows={ROWS}")
    i = 0
    while True:
        i += 1
        try:
            run_once(spark, i)
        except Exception as exc:  # keep running across injected failures
            log(f"iter={i} FAILED: {type(exc).__name__}: {str(exc).splitlines()[0][:200]}")
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
