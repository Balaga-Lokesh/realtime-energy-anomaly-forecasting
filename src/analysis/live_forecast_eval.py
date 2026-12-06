"""Accuracy of the forecasts made live by the streaming job, compared with baselines on exactly the same readings."""

import argparse
import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ml"))
from forecast import build_spark, evaluate  # noqa: E402

OUTPUT_ROOT = Path.home() / "bigdata-output"


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-dir", type=Path, default=OUTPUT_ROOT / "features")
    p.add_argument("--predictions-dir", type=Path, default=OUTPUT_ROOT / "predictions")
    p.add_argument("--results-dir", type=Path, default=OUTPUT_ROOT / "results")
    return p.parse_args()


def main():
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    args.results_dir.mkdir(parents=True, exist_ok=True)

    features = (spark.read.parquet(f"file://{args.features_dir.resolve()}")
                .dropDuplicates(["household_id", "ts"]))
    preds = (spark.read.parquet(f"file://{args.predictions_dir.resolve()}")
             .dropDuplicates(["household_id", "target_ts"]))
    actual = features.select("household_id", F.col("ts").alias("target_ts"), F.col("energy_kwh").alias("label"),
                             F.col("lag_48").alias("seasonal_naive_day"))
    at_forecast_time = features.select("household_id", "ts", F.col("energy_kwh").alias("persistence"))
    joined = (preds.join(actual, ["household_id", "target_ts"])
              .join(at_forecast_time, ["household_id", "ts"])
              .dropna(subset=["seasonal_naive_day"])
              .cache())

    n = joined.count()
    span = joined.agg(F.min("target_ts"), F.max("target_ts"), F.countDistinct("household_id")).first()
    print(f"\nLive forecasts matched to actual readings: {n:,} | {span[2]} households | {span[0]} -> {span[1]}")
    print(f"(forecasts without an arrived actual yet are excluded)\n")

    rows = []
    for name, col in [("live_gbt", "predicted_kwh"), ("persistence", "persistence"),
                      ("seasonal_naive_day", "seasonal_naive_day")]:
        m = evaluate(joined, col)
        rows.append({"model": name, **m})
        print(f"  {name:20s} {m}")

    print("\n=== Aggregate demand error by day (WAPE of the all-household total per half-hour) ===")
    per_half_hour = joined.groupBy("target_ts").agg(
        F.sum("label").alias("y"), F.sum("predicted_kwh").alias("gbt"), F.sum("persistence").alias("persist"))
    (per_half_hour.groupBy(F.to_date("target_ts").alias("day"))
     .agg(F.count("*").alias("half_hours"),
          F.round(F.sum("y"), 1).alias("actual_kwh"),
          F.round(100 * F.sum(F.abs(F.col("gbt") - F.col("y"))) / F.sum("y"), 2).alias("gbt_wape_pct"),
          F.round(100 * F.sum(F.abs(F.col("persist") - F.col("y"))) / F.sum("y"), 2).alias("persistence_wape_pct"))
     .orderBy("day").show(60, truncate=False))

    pd.DataFrame(rows).to_csv(args.results_dir / "live_forecast_eval.csv", index=False)
    print(f"Saved {args.results_dir / 'live_forecast_eval.csv'}")
    spark.stop()


if __name__ == "__main__":
    main()
