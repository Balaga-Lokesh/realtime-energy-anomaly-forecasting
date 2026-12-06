"""Read smart-meter events from Kafka with Spark Structured Streaming, then parse, validate and window them."""

import argparse
import shutil
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

EVENT_SCHEMA = StructType([
    StructField("household_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("energy_kwh", DoubleType()),
    StructField("acorn_group", StringType()),
    StructField("tariff_type", StringType()),
    StructField("event_time", StringType()),
    StructField("source_block", StringType()),
])
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"
DEFAULT_CHECKPOINT_DIR = Path.home() / "spark-checkpoints" / "ingest_stream"


def build_spark(app_name="energy-ingest-stream"):
    return (SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.jars.packages", KAFKA_PACKAGE)
            # ~/.bashrc points HADOOP_CONF_DIR at the lab HDFS; keep this job on the local filesystem.
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())


def read_kafka(spark, bootstrap, topic, starting_offsets, max_offsets_per_trigger=None):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", starting_offsets))
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets_per_trigger)
    return reader.load()


def parse_events(kafka_df):
    event = F.from_json(F.col("value").cast("string"), EVENT_SCHEMA)
    return (kafka_df
            .select(F.col("partition").alias("kafka_partition"), event.alias("e"))
            .select("kafka_partition", "e.*")
            # try_* returns null instead of failing the query (Spark 4 runs in ANSI mode by default).
            .withColumn("ts", F.try_to_timestamp("timestamp", F.lit("yyyy-MM-dd'T'HH:mm:ssX")))
            .withColumn("event_time", F.try_to_timestamp("event_time", F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX"))))


def add_reject_reason(df):
    reason = (F.when(F.col("household_id").isNull() | F.col("ts").isNull(), "malformed")
              .when(F.col("energy_kwh").isNull(), "null_energy")
              .when(F.col("energy_kwh") < 0, "negative_energy")
              .when((F.minute("ts") % 30 != 0) | (F.second("ts") != 0), "off_grid_timestamp"))
    return df.withColumn("reject_reason", reason)


def report_batch(batch_df, batch_id):
    batch_df = batch_df.persist()
    latency = (F.unix_micros(F.current_timestamp()) - F.unix_micros("event_time")) / 1e6
    s = batch_df.agg(
        F.count("*").alias("total"),
        F.count(F.when(F.col("reject_reason").isNull(), 1)).alias("valid"),
        F.countDistinct("household_id").alias("households"),
        F.countDistinct("kafka_partition").alias("partitions"),
        F.min("ts").alias("first_ts"),
        F.max("ts").alias("last_ts"),
        F.avg(latency).alias("avg_latency"),
        F.max(latency).alias("max_latency"),
    ).first()
    if s.total:
        rejected = {r["reject_reason"]: r["count"] for r in
                    batch_df.where(F.col("reject_reason").isNotNull()).groupBy("reject_reason").count().collect()}
        print(f"[monitor] batch {batch_id}: {s.total} events from {s.partitions} partitions, "
              f"{s.households} households | valid {s.valid} | rejected {rejected or 0} | "
              f"reading time {s.first_ts} -> {s.last_ts} | "
              f"latency avg {s.avg_latency:.2f}s max {s.max_latency:.2f}s")
    batch_df.unpersist()


def demand_windows(valid_df, window, watermark):
    return (valid_df
            .withWatermark("ts", watermark)
            .groupBy(F.window("ts", window))
            .agg(F.count("*").alias("readings"),
                 # Exact distinct counts are unsupported in streaming aggregations; rsd=0.01 is exact at this scale.
                 F.approx_count_distinct("household_id", rsd=0.01).alias("households"),
                 F.round(F.sum("energy_kwh"), 3).alias("total_kwh"),
                 F.round(F.avg("energy_kwh"), 4).alias("avg_kwh"),
                 F.round(F.max("energy_kwh"), 3).alias("max_kwh"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "readings", "households", "total_kwh", "avg_kwh", "max_kwh"))


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="energy-readings")
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                   help="only used on the first run; afterwards the checkpoint decides where to resume")
    p.add_argument("--max-offsets-per-trigger", type=int, help="cap events per micro-batch")
    p.add_argument("--trigger", default="5 seconds", help="micro-batch interval")
    p.add_argument("--window", default="1 hour", help="event-time window for demand aggregation")
    p.add_argument("--watermark", default="1 hour", help="how late an event may arrive and still be counted")
    p.add_argument("--checkpoint-dir", type=Path, default=DEFAULT_CHECKPOINT_DIR)
    p.add_argument("--fresh", action="store_true", help="delete this job's checkpoints and start over")
    return p.parse_args()


def main():
    args = parse_args()
    ckpt = args.checkpoint_dir.resolve()
    if args.fresh:
        shutil.rmtree(ckpt, ignore_errors=True)

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = read_kafka(spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets_per_trigger)
    events = add_reject_reason(parse_events(kafka_df))
    valid = events.where(F.col("reject_reason").isNull())

    monitor = (events.writeStream
               .queryName("validation_monitor")
               .foreachBatch(report_batch)
               .option("checkpointLocation", f"file://{ckpt / 'monitor'}")
               .trigger(processingTime=args.trigger)
               .start())

    demand = (demand_windows(valid, args.window, args.watermark).writeStream
              .queryName("demand_windows")
              .outputMode("append")
              .format("console")
              .option("truncate", False)
              .option("numRows", 50)
              .option("checkpointLocation", f"file://{ckpt / 'demand'}")
              .trigger(processingTime=args.trigger)
              .start())

    print(f"Streaming from '{args.topic}' | checkpoints in {ckpt} | Spark UI at http://localhost:4040 | Ctrl+C to stop")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping queries ...")
    finally:
        for q in (monitor, demand):
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
