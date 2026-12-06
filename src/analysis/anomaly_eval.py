"""Evaluate anomaly-alert rules by injecting synthetic anomalies of known timing and size into real readings."""

import argparse
import calendar
import os
import random
import sys
from datetime import date
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F

STREAMING_DIR = Path(__file__).resolve().parents[1] / "streaming"
sys.path.insert(0, str(STREAMING_DIR))
from features import HALF_HOUR, SLOTS_PER_DAY, compute_features  # noqa: E402

OUTPUT_ROOT = Path.home() / "bigdata-output"
WINDOW_READINGS = 7 * SLOTS_PER_DAY
# (kind, length in half-hours, kWh added per half-hour). A 1 kW heater left on adds 0.5 kWh per half-hour.
INJECTIONS = [("spike", 1, 0.5), ("spike", 1, 1.0), ("spike", 1, 2.0),
              ("sustained", 4, 0.3), ("sustained", 4, 0.6), ("sustained", 4, 1.0)]
SCORE_SCHEMA = ("household_id STRING, ts_sec LONG, energy_kwh DOUBLE, "
                "z_rolling DOUBLE, z_seasonal DOUBLE, z_seasonal_log DOUBLE")
SCORES = {"rolling_z": "z_rolling", "seasonal_z": "z_seasonal", "seasonal_z_log": "z_seasonal_log"}
THRESHOLDS = [3, 4, 5, 6]
COMBINED = (4, 6)  # (sustained threshold, spike threshold) on the log-scale time-of-day z-score


def build_spark():
    # Python workers import features.py; they inherit PYTHONPATH from the Spark JVM.
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(STREAMING_DIR), os.environ.get("PYTHONPATH")) if p)
    return (SparkSession.builder.master("local[*]").appName("anomaly-eval")
            .config("spark.driver.memory", "6g")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate())


def score_household(pdf):
    """Replay one household's readings in time order through the same feature code the stream uses."""
    pdf = pdf.sort_values("ts_sec")
    hist, rows = {}, []
    window_secs = WINDOW_READINGS * HALF_HOUR
    for t, x in zip(pdf["ts_sec"].tolist(), pdf["energy_kwh"].tolist()):
        f = compute_features(hist, t, x)
        rows.append((f["z_rolling"], f["z_seasonal"], f["z_seasonal_log"]))
        hist[t] = x
        if len(hist) > WINDOW_READINGS + SLOTS_PER_DAY:
            hist = {k: v for k, v in hist.items() if k > t - window_secs}
    z = pd.DataFrame(rows, columns=["z_rolling", "z_seasonal", "z_seasonal_log"], index=pdf.index)
    return pd.concat([pdf[["household_id", "ts_sec", "energy_kwh"]], z], axis=1)


def plan_injections(days, per_config, seed):
    """Pick distinct household-days and place one anomaly on each; times as epoch seconds (UTC, like the data)."""
    rng = random.Random(seed)
    chosen = rng.sample(days, per_config * len(INJECTIONS))
    rows = []
    for event_id, (household, day) in enumerate(chosen):
        kind, length, size = INJECTIONS[event_id % len(INJECTIONS)]
        start = calendar.timegm(date.fromisoformat(day).timetuple()) + rng.randrange(SLOTS_PER_DAY - length + 1) * HALF_HOUR
        rows += [(event_id, household, start + i * HALF_HOUR, kind, length, size) for i in range(length)]
    return rows


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-dir", type=Path, default=OUTPUT_ROOT / "features")
    p.add_argument("--results-dir", type=Path, default=OUTPUT_ROOT / "results")
    p.add_argument("--test-start", default="2013-10-01")
    p.add_argument("--test-end", default="2014-01-01")
    p.add_argument("--per-config", type=int, default=100, help="injected events per (kind, size) configuration")
    p.add_argument("--max-false-per-day", type=float, default=0.2,
                   help="alert budget per household per day used to pick the recommended rule")
    p.add_argument("--seed", type=int, default=42)
    return p.parse_args()


def main():
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    args.results_dir.mkdir(parents=True, exist_ok=True)
    start_sec = calendar.timegm(date.fromisoformat(args.test_start).timetuple())
    end_sec = calendar.timegm(date.fromisoformat(args.test_end).timetuple())

    readings = (spark.read.parquet(f"file://{args.features_dir.resolve()}")
                .dropDuplicates(["household_id", "ts"])
                .select("household_id", F.unix_timestamp("ts").alias("ts_sec"), "energy_kwh")
                .where((F.col("ts_sec") >= start_sec - WINDOW_READINGS * HALF_HOUR) & (F.col("ts_sec") < end_sec))
                .cache())

    days = [(r.household_id, r.day) for r in readings.where(F.col("ts_sec") >= start_sec)
            .groupBy("household_id", F.date_format(F.timestamp_seconds("ts_sec"), "yyyy-MM-dd").alias("day"))
            .count().where("count = 48").orderBy("household_id", "day").collect()]
    inj = spark.createDataFrame(plan_injections(days, args.per_config, args.seed),
                                "event_id INT, household_id STRING, ts_sec LONG, kind STRING, length INT, size DOUBLE")
    print(f"Test household-days: {len(days):,} | injected events: {inj.select('event_id').distinct().count()} "
          f"({args.per_config} per configuration) on distinct household-days")

    injected = (readings.join(inj.select("household_id", "ts_sec", "size"), ["household_id", "ts_sec"], "left")
                .withColumn("energy_kwh", F.col("energy_kwh") + F.coalesce("size", F.lit(0.0)))
                .drop("size"))
    scored = (injected.groupBy("household_id").applyInPandas(score_household, SCORE_SCHEMA)
              .where(F.col("ts_sec") >= start_sec)
              .join(inj, ["household_id", "ts_sec"], "left"))

    w = Window.partitionBy("household_id").orderBy("ts_sec")
    rules = {}
    for name, col in SCORES.items():
        for thr in THRESHOLDS:
            flag = F.coalesce(F.abs(F.col(col)) > thr, F.lit(False))
            rules[(name, thr)] = flag
            if name != "rolling_z":
                # Persistence rule: this and the previous half-hour are both flagged.
                prev = F.coalesce(F.lag(flag).over(w), F.lit(False)) & (F.lag("ts_sec").over(w) == F.col("ts_sec") - HALF_HOUR)
                rules[(f"{name}_2_in_a_row", thr)] = F.coalesce(flag & prev, F.lit(False))
    # Two-tier rule: a sustained alert (2 in a row) at a lower threshold, or a single-reading spike at a higher one.
    rules[(f"combined_log_2row{COMBINED[0]}_or_spike{COMBINED[1]}", float("nan"))] = (
        rules[("seasonal_z_log_2_in_a_row", COMBINED[0])]
        | F.coalesce(F.abs(F.col("z_seasonal_log")) > COMBINED[1], F.lit(False)))
    cols = {f"r{i}": expr for i, expr in enumerate(rules.values())}
    flagged = scored.select("household_id", "ts_sec", "event_id", "kind", "size",
                            *[e.cast("int").alias(c) for c, e in cols.items()]).cache()

    detected = (flagged.where(F.col("event_id").isNotNull())
                .groupBy("event_id", "kind", "size").agg(*[F.max(c).alias(c) for c in cols])
                .groupBy("kind", "size").agg(*[F.avg(c).alias(c) for c in cols])
                .orderBy("kind", "size").collect())
    normal = flagged.where(F.col("event_id").isNull())
    n_normal = normal.count()
    n_hh_days = flagged.select("household_id", (F.col("ts_sec") / 86400).cast("long")).distinct().count()
    false_counts = normal.agg(*[F.sum(c).alias(c) for c in cols]).first().asDict()

    rows = []
    for (name, thr), c in zip(rules.keys(), cols):
        row = {"rule": name, "threshold": thr,
               "false_alerts_per_household_day": round(false_counts[c] / n_hh_days, 3),
               "false_alert_pct": round(100 * false_counts[c] / n_normal, 2)}
        row.update({f"{d.kind}_{d.size:g}": round(d[c], 2) for d in detected})
        rows.append(row)
    table = pd.DataFrame(rows)
    table.to_csv(args.results_dir / "anomaly_eval.csv", index=False)

    pd.set_option("display.width", 200)
    print("\n=== Detection rate per injected event (share detected) and false alerts on non-injected readings ===")
    print("    spike_X = one half-hour with +X kWh | sustained_X = 2 hours with +X kWh per half-hour")
    print(table.sort_values(["rule", "threshold"]).to_string(index=False))

    within = table[table["false_alerts_per_household_day"] <= args.max_false_per_day].copy()
    detect_cols = [c for c in table.columns if c.startswith(("spike_", "sustained_"))]
    if not within.empty:
        within["mean_detection"] = within[detect_cols].mean(axis=1).round(3)
        print(f"\n=== Rules within {args.max_false_per_day} false alerts per household per day, best first ===")
        print(within.sort_values("mean_detection", ascending=False)
              [["rule", "threshold", "false_alerts_per_household_day", "mean_detection"] + detect_cols]
              .head(8).to_string(index=False))
    print(f"\nSaved {args.results_dir / 'anomaly_eval.csv'}")
    spark.stop()


if __name__ == "__main__":
    main()
