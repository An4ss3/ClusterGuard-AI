"""Smoke test: Spark 3.5.5 <-> Kafka 7.5.0 connector (batch read and write).

Run from cg-spark-client with --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5
"""
from pyspark.sql import SparkSession, functions as F

BS = "kafka:29092"
TOPIC = "cg.smoke"

spark = SparkSession.builder.appName("cg-smoke-spark-kafka").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

(spark.range(5)
 .select(F.col("id").cast("string").alias("key"),
         F.to_json(F.struct(F.lit("cg.smoke.v1").alias("schema"), F.col("id"))).alias("value"))
 .write.format("kafka").option("kafka.bootstrap.servers", BS).option("topic", TOPIC).save())

df = (spark.read.format("kafka").option("kafka.bootstrap.servers", BS)
      .option("subscribe", TOPIC).option("startingOffsets", "earliest").load())
n = df.filter(F.col("value").cast("string").contains("cg.smoke.v1")).count()
print(f"SMOKE_SPARK_KAFKA rows_with_marker={n}", flush=True)
spark.stop()
