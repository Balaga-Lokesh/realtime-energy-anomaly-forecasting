"""Summarise the streaming feature output: coverage, anomaly rates by threshold, and when anomalies are flagged."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-dir", type=Path, default=Path.home() / "bigdata-output" / "features")
    return p.parse_args()


def main():
    args = parse_args()
    spark = (SparkSession.builder.master("local[*]").appName("feature-summary")
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(f"file://{args.features_dir.resolve()}").cache()
    scored = df.where(F.col("z_seasonal").isNotNull())

    print("\n=== Coverage ===")
    df.agg(F.count("*").alias("readings"), F.countDistinct("household_id").alias("households"),
           F.min("ts").alias("first"), F.max("ts").alias("last"),
           F.count("z_seasonal").alias("scored"),
           F.count("lag_336").alias("with_lag_336")).show(truncate=False)

    print("=== Share of scored readings flagged, by threshold: time-of-day z vs plain rolling z ===")
    n_households, n_days = scored.agg(F.countDistinct("household_id"), F.countDistinct(F.to_date("ts"))).first()
    rows = []
    for thr in (3, 4, 5, 6):
        seasonal = scored.where(F.abs("z_seasonal") > thr).count()
        rolling = scored.where(F.abs("z_rolling") > thr).count()
        total = scored.count()
        rows.append((thr, seasonal, round(100 * seasonal / total, 2),
                     round(seasonal / (n_households * n_days), 2), rolling, round(100 * rolling / total, 2)))
    spark.createDataFrame(rows, "threshold INT, seasonal_flags LONG, seasonal_pct DOUBLE, "
                                "seasonal_per_household_day DOUBLE, rolling_flags LONG, rolling_pct DOUBLE") \
        .show(truncate=False)

    print("=== Direction of seasonal flags (|z| > 3): spikes vs drops ===")
    scored.where(F.abs("z_seasonal") > 3) \
        .groupBy(F.when(F.col("z_seasonal") > 0, "spike").otherwise("drop").alias("direction")).count().show()

    print("=== Flags by hour of day (|z| > 3): plain rolling z piles up at the evening peak ===")
    scored.groupBy("hour").agg(
        F.count(F.when(F.abs("z_seasonal") > 3, 1)).alias("seasonal_flags"),
        F.count(F.when(F.abs("z_rolling") > 3, 1)).alias("rolling_flags"),
    ).orderBy("hour").show(24)

    print("=== Households with the most seasonal flags (|z| > 3) ===")
    scored.groupBy("household_id", "acorn_group").agg(
        F.count("*").alias("scored"),
        F.count(F.when(F.abs("z_seasonal") > 3, 1)).alias("flags"),
        F.round(F.avg("energy_kwh"), 3).alias("avg_kwh"),
    ).withColumn("flag_pct", F.round(100 * F.col("flags") / F.col("scored"), 1)) \
        .orderBy(F.desc("flags")).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
