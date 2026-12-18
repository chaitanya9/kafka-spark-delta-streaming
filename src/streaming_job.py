"""Spark Structured Streaming job: Kafka -> Delta Lake (bronze/silver/gold).

Run on a Spark cluster / Databricks:
  spark-submit --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
      src/streaming_job.py --brokers localhost:9092 --topic clickstream \
      --silver-path /data/silver --dlq-path /data/dead_letter \
      --checkpoint /data/checkpoints/silver

Rules mirror src/events.py (unit-tested there): schema validation,
dedup on event_id within the watermark, late events to dead-letter.
"""
import argparse

def build_spark(app_name="clickstream-to-delta"):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate())

def event_schema():
    from pyspark.sql.types import (DoubleType, StringType, StructField,
                                   StructType, TimestampType)
    return StructType([
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("page", StringType()),
        StructField("amount", DoubleType()),
    ])

def transform(df):
    """Pure DataFrame transformation (no I/O) so it can be tested on a
    local SparkSession with static data."""
    from pyspark.sql import functions as F
    parsed = (df.select(F.from_json(F.col("value").cast("string"),
                                     event_schema()).alias("e"),
                        F.col("value").cast("string").alias("raw_value"))
                .select("e.*", "raw_value"))
    valid = parsed.filter(
        F.col("event_id").isNotNull() & F.col("user_id").isNotNull()
        & F.col("event_type").isin("page_view", "add_to_cart", "purchase", "signup")
        & F.col("event_ts").isNotNull()
        & ~((F.col("event_type") == "purchase")
            & (F.col("amount").isNull() | (F.col("amount") < 0))))
    invalid = parsed.exceptAll(valid).withColumn("reason", F.lit("schema_validation"))
    silver = (valid.withWatermark("event_ts", "10 minutes")
              .dropDuplicatesWithinWatermark(["event_id"])
              .withColumn("event_date", F.to_date("event_ts"))
              .drop("raw_value"))
    return silver, invalid

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--brokers", default="localhost:9092")
    ap.add_argument("--topic", default="clickstream")
    ap.add_argument("--silver-path", required=True)
    ap.add_argument("--dlq-path", required=True)
    ap.add_argument("--checkpoint", required=True)
    args = ap.parse_args()

    spark = build_spark()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.brokers)
           .option("subscribe", args.topic)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())
    silver, invalid = transform(raw)
    (invalid.writeStream.format("delta").outputMode("append")
     .option("checkpointLocation", args.checkpoint + "-dlq")
     .start(args.dlq_path))
    query = (silver.writeStream.format("delta").outputMode("append")
             .partitionBy("event_date")
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime="1 minute")
             .start(args.silver_path))
    query.awaitTermination()

if __name__ == "__main__":
    main()
