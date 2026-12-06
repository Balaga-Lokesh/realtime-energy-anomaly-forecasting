"""Train and evaluate Spark MLlib short-term forecasting models on the streaming feature output."""

import argparse
import sys
import time
from pathlib import Path

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "streaming"))
from features_stream import load_holidays  # noqa: E402
# Only features the stream already produces for the reading at t, plus the target time's calendar,
# so a trained model can score the live stream with no extra state.
from forecast_features import CATEGORICAL, NUMERIC, REQUIRED, add_target_features  # noqa: E402

OUTPUT_ROOT = Path.home() / "bigdata-output"
WEATHER_CSV = Path(__file__).resolve().parents[2] / "data" / "raw" / "weather_hourly_darksky.csv"
WEATHER_COLS = ["w_temperature", "w_apparent_temperature", "w_humidity"]
BASELINES = {"persistence": "energy_kwh", "seasonal_naive_day": "snaive_day", "seasonal_naive_week": "snaive_week"}


def load_weather(spark):
    """Hourly observed weather keyed by epoch hour, which avoids any time-zone conversion between pandas and Spark."""
    w = pd.read_csv(WEATHER_CSV, usecols=["time", "temperature", "apparentTemperature", "humidity"])
    w["hour_key"] = (pd.to_datetime(w["time"]) - pd.Timestamp("1970-01-01")).dt.total_seconds() // 3600
    rows = list(zip(w["hour_key"].astype(int).tolist(), w["temperature"].astype(float).tolist(),
                    w["apparentTemperature"].astype(float).tolist(), w["humidity"].astype(float).tolist()))
    return spark.createDataFrame(rows, "hour_key LONG, " + ", ".join(f"{c} DOUBLE" for c in WEATHER_COLS))


def add_weather(data, weather):
    # Weather at the target hour. Observed values stand in for a weather forecast (an optimistic assumption).
    return (data.withColumn("hour_key", F.floor(F.unix_timestamp("target_ts") / 3600).cast("long"))
            .join(F.broadcast(weather), "hour_key", "left")
            .dropna(subset=WEATHER_COLS))


def build_spark():
    return (SparkSession.builder.master("local[*]").appName("energy-forecast")
            .config("spark.driver.memory", "6g")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate())


def make_dataset(df, holidays, h):
    """One row per reading at t, labelled with the same household's reading at t + h half-hours."""
    w = Window.partitionBy("household_id").orderBy("ts")
    labelled = (df
                .withColumn("label", F.lead("energy_kwh", h).over(w))
                .withColumn("label_ts", F.lead("ts", h).over(w))
                # Baselines for the target time: same slot yesterday / last week, both already in the past at t.
                .withColumn("snaive_day", F.lead("lag_48", h).over(w))
                .withColumn("snaive_week", F.lead("lag_336", h).over(w)))
    return (add_target_features(labelled, holidays, h)
            .where(F.col("label_ts") == F.col("target_ts"))  # skip gaps in the data
            .dropna(subset=REQUIRED + ["label", "snaive_day", "snaive_week"]))


def build_pipelines(numeric):
    indexer = StringIndexer(inputCols=["acorn_group", "tariff_type"], outputCols=["acorn_idx", "tariff_idx"],
                            handleInvalid="keep")
    one_hot = OneHotEncoder(inputCols=CATEGORICAL, outputCols=[f"{c}_oh" for c in CATEGORICAL], handleInvalid="keep")
    lr_features = VectorAssembler(inputCols=numeric + [f"{c}_oh" for c in CATEGORICAL], outputCol="features")
    tree_features = VectorAssembler(inputCols=numeric + CATEGORICAL, outputCol="features")
    return {
        "linear_regression": Pipeline(stages=[
            indexer, one_hot, lr_features,
            LinearRegression(regParam=0.001, elasticNetParam=0.0, maxIter=100)]),
        "random_forest": Pipeline(stages=[
            indexer, tree_features,
            RandomForestRegressor(numTrees=60, maxDepth=10, minInstancesPerNode=20, subsamplingRate=0.7,
                                  featureSubsetStrategy="onethird", seed=42)]),
        "gbt": Pipeline(stages=[
            indexer, tree_features,
            GBTRegressor(maxIter=60, maxDepth=6, stepSize=0.1, subsamplingRate=0.8, seed=42)]),
    }


def evaluate(pred_df, col):
    err = F.col(col) - F.col("label")
    denom = F.abs("label") + F.abs(col)
    m = pred_df.agg(
        F.avg(F.abs(err)).alias("mae"),
        F.sqrt(F.avg(err * err)).alias("rmse"),
        (F.sum(F.abs(err)) / F.sum("label")).alias("wape"),
        F.avg(F.when(denom > 0, 2 * F.abs(err) / denom).otherwise(0.0)).alias("smape"),
    ).first().asDict()
    # Aggregate demand: sum all households at each target time, then compare (household errors partly cancel).
    agg = pred_df.groupBy("target_ts").agg(F.sum("label").alias("y"), F.sum(col).alias("p"))
    m["aggregate_wape"] = agg.agg(F.sum(F.abs(F.col("p") - F.col("y"))) / F.sum("y")).first()[0]
    return {k: round(v, 4) for k, v in m.items()}


def feature_importances(model):
    names = model.stages[-2].getInputCols()
    scores = model.stages[-1].featureImportances.toArray()
    return sorted(zip(names, scores), key=lambda x: -x[1])


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-dir", type=Path, default=OUTPUT_ROOT / "features")
    p.add_argument("--models-dir", type=Path, default=OUTPUT_ROOT / "models")
    p.add_argument("--results-dir", type=Path, default=OUTPUT_ROOT / "results")
    p.add_argument("--test-start", default="2013-10-01", help="rows from this date on are the test set")
    p.add_argument("--test-end", default="2014-01-01", help="test rows stop before this date (keeps the test set fixed)")
    p.add_argument("--weather", action="store_true", help="add temperature, apparent temperature and humidity "
                                                           "at the target hour; outputs get a _weather suffix")
    p.add_argument("--horizons", type=int, nargs="+", default=[1, 2, 3, 4], help="steps ahead, in half-hours")
    p.add_argument("--models", nargs="+", default=["linear_regression", "random_forest", "gbt"])
    return p.parse_args()


def main():
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    args.results_dir.mkdir(parents=True, exist_ok=True)

    # foreachBatch output is at-least-once, so drop any rows written twice after a restart.
    features = (spark.read.parquet(f"file://{args.features_dir.resolve()}")
                .dropDuplicates(["household_id", "ts"])
                .cache())
    holidays = load_holidays(spark)
    weather = load_weather(spark) if args.weather else None
    numeric = NUMERIC + WEATHER_COLS if args.weather else NUMERIC
    suffix = "_weather" if args.weather else ""
    test_start = F.to_timestamp(F.lit(args.test_start))
    test_end = F.to_timestamp(F.lit(args.test_end))
    print(f"Feature rows: {features.count():,} | test period {args.test_start} to {args.test_end} | "
          f"weather features: {'yes' if args.weather else 'no'}")

    results, importances = [], []
    for h in args.horizons:
        data = make_dataset(features, holidays, h)
        if weather is not None:
            data = add_weather(data, weather)
        train = data.where(F.col("target_ts") < test_start).cache()
        test = data.where((F.col("ts") >= test_start) & (F.col("target_ts") < test_end)).cache()
        n_train, n_test = train.count(), test.count()
        print(f"\n=== Horizon t+{h} ({h * 30} min ahead): train {n_train:,} rows | test {n_test:,} rows ===")

        for name, col in BASELINES.items():
            m = evaluate(test, col)
            results.append({"horizon": h, "model": name, **m, "train_secs": 0.0})
            print(f"  {name:22s} {m}")

        pipelines = build_pipelines(numeric)
        for name in args.models:
            started = time.time()
            model = pipelines[name].fit(train)
            secs = round(time.time() - started, 1)
            preds = model.transform(test).withColumn("prediction", F.greatest(F.col("prediction"), F.lit(0.0)))
            m = evaluate(preds, "prediction")
            results.append({"horizon": h, "model": name, **m, "train_secs": secs})
            print(f"  {name:22s} {m} | trained in {secs}s")
            model.write().overwrite().save(f"file://{(args.models_dir / f'forecast_h{h}_{name}{suffix}').resolve()}")
            if name in ("random_forest", "gbt"):
                importances += [{"horizon": h, "model": name, "feature": f, "importance": round(s, 4)}
                                for f, s in feature_importances(model)]

        train.unpersist()
        test.unpersist()

    table = pd.DataFrame(results)
    table.to_csv(args.results_dir / f"forecast_metrics{suffix}.csv", index=False)
    pd.DataFrame(importances).to_csv(args.results_dir / f"feature_importance{suffix}.csv", index=False)

    print("\n=== Test-set results (lower is better) ===")
    print(table.to_string(index=False))
    if importances:
        imp = pd.DataFrame(importances)
        top = imp[imp["horizon"] == args.horizons[0]]
        print(f"\n=== Top features, horizon t+{args.horizons[0]} ===")
        for model_name, grp in top.groupby("model"):
            print(f"  {model_name}: " + ", ".join(f"{r.feature} {r.importance:.3f}" for r in grp.head(6).itertuples()))
    print(f"\nSaved metrics and feature importances to {args.results_dir}, models to {args.models_dir}")
    spark.stop()


if __name__ == "__main__":
    main()
