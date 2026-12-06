"""Cluster household-days by the shape of their daily consumption (Spark MLlib K-means) and flag shape anomalies."""

import argparse
from pathlib import Path

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, Window, functions as F

OUTPUT_ROOT = Path.home() / "bigdata-output"
HOURS = [f"h{h:02d}" for h in range(24)]
PERIODS = {"night 00-06": range(0, 6), "morning 06-12": range(6, 12),
           "afternoon 12-18": range(12, 18), "evening 18-24": range(18, 24)}


def build_spark():
    return (SparkSession.builder.master("local[*]").appName("energy-shape-clusters")
            .config("spark.driver.memory", "6g")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate())


def daily_profiles(features):
    """One row per complete household-day: the share of that day's energy used in each hour (sums to 1)."""
    daily = (features
             .groupBy("household_id", F.to_date("ts").alias("date"))
             .agg(F.count("*").alias("readings"), F.sum("energy_kwh").alias("total_kwh"),
                  *[F.sum(F.when(F.col("hour") == h, F.col("energy_kwh"))).alias(f"h{h:02d}") for h in range(24)])
             .where((F.col("readings") == 48) & (F.col("total_kwh") > 0)))
    return daily.select("household_id", "date", "total_kwh",
                        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
                        *[(F.col(c) / F.col("total_kwh")).alias(c) for c in HOURS])


def choose_k(train, k_values):
    assembled = VectorAssembler(inputCols=HOURS, outputCol="features").transform(train).cache()
    evaluator = ClusteringEvaluator(featuresCol="features", metricName="silhouette")
    rows = []
    for k in k_values:
        model = KMeans(k=k, seed=42, maxIter=50).fit(assembled)
        rows.append({"k": k, "silhouette": round(evaluator.evaluate(model.transform(assembled)), 4),
                     "within_cluster_cost": round(model.summary.trainingCost, 2)})
        print(f"  k={k}: silhouette {rows[-1]['silhouette']}, cost {rows[-1]['within_cluster_cost']}")
    assembled.unpersist()
    return pd.DataFrame(rows)


def with_distance(scored, centers):
    """Euclidean distance of each day's profile to its assigned cluster centre, computed in Spark SQL."""
    centre_array = F.array(*[F.array(*[F.lit(float(v)) for v in c]) for c in centers])
    sq = F.zip_with(F.array(*HOURS), F.element_at(centre_array, F.col("cluster") + 1), lambda a, b: (a - b) * (a - b))
    return scored.withColumn("distance", F.sqrt(F.aggregate(sq, F.lit(0.0), lambda acc, x: acc + x)))


def describe_clusters(centers, train_scored):
    stats = {r["cluster"]: r for r in train_scored.groupBy("cluster").agg(
        F.count("*").alias("days"),
        F.round(100 * F.avg(F.col("is_weekend").cast("int")), 1).alias("weekend_pct"),
        F.round(F.avg("total_kwh"), 2).alias("avg_daily_kwh"),
        F.countDistinct("household_id").alias("households"),
    ).collect()}
    rows = []
    for i, c in enumerate(centers):
        row = {"cluster": i, "days": stats[i]["days"], "households": stats[i]["households"],
               "weekend_pct": stats[i]["weekend_pct"], "avg_daily_kwh": stats[i]["avg_daily_kwh"],
               "peak_hour": int(max(range(24), key=lambda h: c[h]))}
        row.update({name: round(100 * sum(c[h] for h in hours), 1) for name, hours in PERIODS.items()})
        rows.append(row)
    return pd.DataFrame(rows)


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-dir", type=Path, default=OUTPUT_ROOT / "features")
    p.add_argument("--models-dir", type=Path, default=OUTPUT_ROOT / "models")
    p.add_argument("--results-dir", type=Path, default=OUTPUT_ROOT / "results")
    p.add_argument("--test-start", default="2013-10-01")
    p.add_argument("--k", type=int, help="number of clusters; if omitted, chosen by silhouette over --k-range")
    p.add_argument("--k-range", type=int, nargs=2, default=[2, 8])
    p.add_argument("--distance-quantile", type=float, default=0.99,
                   help="training-distance quantile above which a day's shape is flagged as anomalous")
    return p.parse_args()


def main():
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    args.results_dir.mkdir(parents=True, exist_ok=True)

    features = spark.read.parquet(f"file://{args.features_dir.resolve()}").dropDuplicates(["household_id", "ts"])
    days = daily_profiles(features).cache()
    test_start = F.to_date(F.lit(args.test_start))
    train = days.where(F.col("date") < test_start).cache()
    print(f"Complete household-days: {days.count():,} (train {train.count():,}, test from {args.test_start})")

    print("\n=== Choosing k (higher silhouette = better separated clusters) ===")
    k_table = choose_k(train, range(args.k_range[0], args.k_range[1] + 1))
    k = args.k or int(k_table.sort_values("silhouette", ascending=False).iloc[0]["k"])
    print(f"Using k = {k}")

    model = Pipeline(stages=[VectorAssembler(inputCols=HOURS, outputCol="features"),
                             KMeans(k=k, seed=42, maxIter=50, predictionCol="cluster")]).fit(train)
    model.write().overwrite().save(f"file://{(args.models_dir / 'shape_kmeans').resolve()}")
    centers = [c.tolist() for c in model.stages[-1].clusterCenters()]

    scored = with_distance(model.transform(days).drop("features"), centers).cache()
    train_scored = scored.where(F.col("date") < test_start)
    threshold = train_scored.approxQuantile("distance", [args.distance_quantile], 0.001)[0]

    # A household's usual shape = the cluster its training days fall into most often.
    usual = (train_scored.groupBy("household_id", "cluster").count()
             .withColumn("rank", F.row_number().over(Window.partitionBy("household_id").orderBy(F.desc("count"))))
             .where("rank = 1").select("household_id", F.col("cluster").alias("usual_cluster")))
    scored = (scored.join(usual, "household_id", "left")
              .withColumn("shape_anomaly", F.col("distance") > threshold)
              .withColumn("habit_shift", F.col("cluster") != F.col("usual_cluster")))
    test = scored.where(F.col("date") >= test_start)

    print("\n=== Cluster profiles (share of daily energy by time of day, %) ===")
    profiles = describe_clusters(centers, train_scored)
    print(profiles.to_string(index=False))

    n_test = test.count()
    n_hh = test.select("household_id").distinct().count()
    shape_flags = test.where("shape_anomaly").count()
    shifts = test.where("habit_shift").count()
    print(f"\n=== Test period ({args.test_start} on): {n_test:,} household-days, {n_hh} households ===")
    print(f"  shape-distance threshold (train {args.distance_quantile:.0%} quantile): {threshold:.4f}")
    print(f"  shape anomalies: {shape_flags} days ({100 * shape_flags / n_test:.2f}%, "
          f"expected ~{100 * (1 - args.distance_quantile):.0f}% if the test period behaves like training)")
    print(f"  days outside the household's usual cluster: {shifts} ({100 * shifts / n_test:.1f}%)")

    print("\n=== Most unusual household-days in the test period ===")
    (test.orderBy(F.desc("distance"))
     .select("household_id", "date", F.round("total_kwh", 2).alias("total_kwh"), "is_weekend",
             "cluster", "usual_cluster", F.round("distance", 4).alias("distance"))
     .show(10, truncate=False))

    print("=== Shape anomalies by month (train vs test drift) ===")
    (scored.groupBy(F.date_format("date", "yyyy-MM").alias("month"))
     .agg(F.count("*").alias("days"), F.round(100 * F.avg(F.col("shape_anomaly").cast("int")), 2).alias("anomaly_pct"),
          F.round(100 * F.avg(F.col("habit_shift").cast("int")), 1).alias("habit_shift_pct"))
     .orderBy("month").show(24, truncate=False))

    k_table.to_csv(args.results_dir / "cluster_k_selection.csv", index=False)
    profiles.to_csv(args.results_dir / "cluster_profiles.csv", index=False)
    pd.DataFrame([{"cluster": i, "hour": h, "share": v} for i, c in enumerate(centers) for h, v in enumerate(c)]) \
        .to_csv(args.results_dir / "cluster_centres.csv", index=False)
    scored.drop("features").write.mode("overwrite").parquet(f"file://{(OUTPUT_ROOT / 'shape_scores').resolve()}")
    print(f"Saved model to {args.models_dir / 'shape_kmeans'}, results to {args.results_dir}, "
          f"household-day scores to {OUTPUT_ROOT / 'shape_scores'}")
    spark.stop()


if __name__ == "__main__":
    main()
