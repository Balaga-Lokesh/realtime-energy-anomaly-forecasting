"""Stateful per-household streaming features and live anomaly flags, built on the Kafka ingest stream."""

import argparse
import csv
import os
import shutil
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from features import FEATURE_COLUMNS, HALF_HOUR, SLOTS_PER_DAY, compute_features
from forecast_features import REQUIRED, add_target_features
from ingest_stream import add_reject_reason, build_spark, parse_events, read_kafka

PROJECT_ROOT = Path(__file__).resolve().parents[2]
HOLIDAYS_CSV = PROJECT_ROOT / "data" / "raw" / "uk_bank_holidays.csv"
# Live runs write to their own folders; ~/bigdata-output/features holds the 2013 training backfill.
DEFAULT_CHECKPOINT_DIR = Path.home() / "spark-checkpoints" / "live"
DEFAULT_OUTPUT_DIR = Path.home() / "bigdata-output" / "live" / "features"
DEFAULT_PREDICTIONS_DIR = Path.home() / "bigdata-output" / "live" / "predictions"

PASS_THROUGH = ["household_id", "ts", "energy_kwh", "acorn_group", "tariff_type",
                "slot", "hour", "day_of_week", "is_weekend", "is_holiday", "event_time"]
OUTPUT_COLUMNS = PASS_THROUGH + FEATURE_COLUMNS
OUTPUT_SCHEMA = (
    "household_id STRING, ts TIMESTAMP, energy_kwh DOUBLE, acorn_group STRING, tariff_type STRING, "
    "slot INT, hour INT, day_of_week INT, is_weekend BOOLEAN, is_holiday BOOLEAN, event_time TIMESTAMP, "
    "history_len INT, lag_1 DOUBLE, lag_2 DOUBLE, lag_48 DOUBLE, lag_336 DOUBLE, mean_2h DOUBLE, mean_24h DOUBLE, "
    "roll_mean DOUBLE, roll_std DOUBLE, z_rolling DOUBLE, slot_mean DOUBLE, resid_std DOUBLE, z_seasonal DOUBLE, "
    "z_seasonal_log DOUBLE, is_anomaly BOOLEAN, alert STRING"
)
# Binary-encoded numpy arrays: PySpark 4.2's Python worker fails to parse ARRAY columns in a state schema.
# last_z_log carries the previous reading's log z-score across micro-batches for the 'sustained' alert.
STATE_SCHEMA = "ts BINARY, energy BINARY, last_z_log DOUBLE"


def load_holidays(spark):
    with open(HOLIDAYS_CSV, newline="") as fh:
        rows = [(date.fromisoformat(r["Bank holidays"]), True) for r in csv.DictReader(fh)]
    return spark.createDataFrame(rows, "date DATE, is_holiday BOOLEAN")


def add_time_features(df, holidays):
    return (df
            .withColumn("ts_sec", F.unix_timestamp("ts"))
            .withColumn("hour", F.hour("ts"))
            .withColumn("slot", F.hour("ts") * 2 + (F.minute("ts") >= 30).cast("int"))
            .withColumn("day_of_week", F.dayofweek("ts"))  # 1 = Sunday ... 7 = Saturday
            .withColumn("is_weekend", F.dayofweek("ts").isin(1, 7))
            .withColumn("date", F.to_date("ts"))
            # Stream-static join: the holiday calendar is small reference data, broadcast to every task.
            .join(F.broadcast(holidays), on="date", how="left")
            .withColumn("is_holiday", F.coalesce("is_holiday", F.lit(False))))


def make_update_fn(window_readings, min_history, std_floor, sustained_threshold, spike_threshold, state_ttl_days):
    window_secs = window_readings * HALF_HOUR
    ttl_secs = state_ttl_days * 24 * 3600

    def update_household(key, pdf_iter, state):
        if state.hasTimedOut:
            state.remove()
            return
        hist, last_z_log = {}, None
        if state.exists:
            ts_bytes, energy_bytes, last_z_log = state.get
            hist = dict(zip(np.frombuffer(ts_bytes, dtype=np.int64).tolist(),
                            np.frombuffer(energy_bytes, dtype=np.float64).tolist()))
        last_ts = max(hist) if hist else None

        pdf = pd.concat(list(pdf_iter), ignore_index=True).sort_values("ts_sec", kind="stable")
        rows = []
        for r in pdf.itertuples(index=False):
            t, x = int(r.ts_sec), float(r.energy_kwh)
            if last_ts is not None and t <= last_ts:
                continue  # duplicate or out-of-order reading for this household
            prev_z_log = last_z_log if last_ts == t - HALF_HOUR else None
            f = compute_features(hist, t, x, window_readings, min_history, std_floor,
                                 sustained_threshold, spike_threshold, prev_z_log)
            rows.append({**{c: getattr(r, c) for c in PASS_THROUGH}, "energy_kwh": x, **f})
            hist[t] = x
            last_ts, last_z_log = t, f["z_seasonal_log"]
            if len(hist) > window_readings + SLOTS_PER_DAY:  # prune during large backfill batches
                hist = {k: v for k, v in hist.items() if k > t - window_secs}

        if hist:
            hist = {k: v for k, v in hist.items() if k > last_ts - window_secs}
            state.update((np.fromiter(hist.keys(), dtype=np.int64).tobytes(),
                          np.fromiter(hist.values(), dtype=np.float64).tobytes(),
                          last_z_log))
            # Evict households that stop reporting, measured in event time (requires the watermark).
            state.setTimeoutTimestamp((last_ts + ttl_secs) * 1000)
        if rows:
            yield pd.DataFrame(rows, columns=OUTPUT_COLUMNS)

    return update_household


def make_forecaster(model_path, holidays, horizon, output_uri):
    """Score each batch with a trained MLlib forecast model, and compare earlier forecasts with arriving actuals."""
    model = PipelineModel.load(f"file://{model_path}")
    pending = {}  # target time -> {household_id: forecast kWh}, waiting for the actual reading

    def forecast(batch_df):
        ready = add_target_features(batch_df.dropna(subset=REQUIRED), holidays, horizon)
        preds = (model.transform(ready)
                 .select("household_id", "ts", "target_ts",
                         F.greatest("prediction", F.lit(0.0)).alias("predicted_kwh")))
        preds.write.mode("append").parquet(output_uri)

        # Times as strings formatted by Spark (session time zone UTC), so keys match regardless of the OS zone.
        for r in preds.select("household_id", F.date_format("target_ts", "yyyy-MM-dd HH:mm").alias("t"),
                              "predicted_kwh").collect():
            pending.setdefault(r.t, {})[r.household_id] = r.predicted_kwh
        matched = {}
        for r in batch_df.select("household_id", F.date_format("ts", "yyyy-MM-dd HH:mm").alias("t"),
                                 "energy_kwh").collect():
            p = pending.get(r.t, {}).get(r.household_id)
            if p is not None:
                m = matched.setdefault(r.t, [0.0, 0.0, 0])
                m[0], m[1], m[2] = m[0] + p, m[1] + r.energy_kwh, m[2] + 1
        for t in sorted(matched)[-3:]:
            p, a, n = matched[t]
            err = f"{100 * (p - a) / a:+.1f}%" if a else "n/a"
            print(f"[forecast] {t} total of {n} households: forecast {p:.2f} kWh | actual {a:.2f} kWh | error {err}")
        for t in matched:
            pending.pop(t, None)
        if pending:
            nxt = max(pending)
            print(f"[forecast] next: {nxt} forecast {sum(pending[nxt].values()):.2f} kWh "
                  f"for {len(pending[nxt])} households ({horizon * 30} min ahead)")
            for t in [t for t in pending if t < min(matched, default=nxt)]:
                del pending[t]  # targets whose actual never arrived (gaps in the data)

    return forecast


def make_batch_writer(output_uri, show_top, forecaster=None):
    def write_batch(batch_df, batch_id):
        batch_df = batch_df.persist()
        s = batch_df.agg(
            F.count("*").alias("rows"),
            F.countDistinct("household_id").alias("households"),
            F.count("z_seasonal").alias("scored"),
            F.count(F.when(F.col("is_anomaly"), 1)).alias("anomalies"),
            F.min("ts").alias("first_ts"),
            F.max("ts").alias("last_ts"),
        ).first()
        if s.rows:
            batch_df.write.mode("append").parquet(output_uri)
            print(f"[features] batch {batch_id}: {s.rows} readings | {s.households} households | "
                  f"{s.scored} scored | {s.anomalies} anomalies | reading time {s.first_ts} -> {s.last_ts}")
            if s.anomalies and show_top:
                (batch_df.where("is_anomaly")
                 .orderBy(F.abs("z_seasonal_log").desc())
                 .select("household_id", "ts", "alert", "energy_kwh",
                         F.round("slot_mean", 3).alias("usual_at_this_time"),
                         F.round("z_seasonal_log", 2).alias("z_log"),
                         F.round("z_seasonal", 2).alias("z_seasonal"),
                         "acorn_group")
                 .show(show_top, truncate=False))
            if forecaster:
                forecaster(batch_df)
        batch_df.unpersist()

    return write_batch


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="energy-readings")
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--max-offsets-per-trigger", type=int)
    p.add_argument("--trigger", default="5 seconds")
    p.add_argument("--watermark", default="1 hour")
    p.add_argument("--window-days", type=int, default=7, help="rolling history kept per household")
    p.add_argument("--min-history-days", type=int, default=3, help="history needed before a reading is scored")
    p.add_argument("--sustained-threshold", type=float, default=4.0,
                   help="log time-of-day |z| that, for two consecutive half-hours, raises a 'sustained' alert")
    p.add_argument("--spike-threshold", type=float, default=6.0,
                   help="log time-of-day |z| that raises a 'spike' alert on a single half-hour")
    p.add_argument("--std-floor", type=float, default=0.05,
                   help="minimum spread (kWh) so near-constant households don't produce huge z-scores")
    p.add_argument("--state-ttl-days", type=int, default=7, help="drop a household's state after this much silence")
    p.add_argument("--show-top", type=int, default=10, help="anomalies printed per batch (0 = none)")
    p.add_argument("--checkpoint-dir", type=Path, default=DEFAULT_CHECKPOINT_DIR)
    p.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    p.add_argument("--forecast-model", type=Path, help="saved MLlib PipelineModel to score live, e.g. models/forecast_h1_gbt")
    p.add_argument("--forecast-horizon", type=int, default=1, help="horizon (half-hours) the forecast model was trained for")
    p.add_argument("--predictions-dir", type=Path, default=DEFAULT_PREDICTIONS_DIR)
    p.add_argument("--fresh", action="store_true", help="delete this job's checkpoints and outputs first")
    return p.parse_args()


def main():
    args = parse_args()
    ckpt, out, pred_out = args.checkpoint_dir.resolve(), args.output_dir.resolve(), args.predictions_dir.resolve()
    if args.fresh:
        for d in (ckpt, out, pred_out):
            shutil.rmtree(d, ignore_errors=True)

    # Python workers must be able to import features.py; they inherit PYTHONPATH from the Spark JVM.
    here = str(Path(__file__).resolve().parent)
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (here, os.environ.get("PYTHONPATH")) if p)
    # PySpark's own pandas serializer triggers a pandas FutureWarning on all-null columns (e.g. no alerts in a batch).
    os.environ["PYTHONWARNINGS"] = "ignore::FutureWarning"

    spark = build_spark("energy-features-stream")
    spark.sparkContext.setLogLevel("WARN")

    events = add_reject_reason(parse_events(read_kafka(
        spark, args.bootstrap, args.topic, args.starting_offsets, args.max_offsets_per_trigger)))
    holidays = load_holidays(spark)
    valid = add_time_features(events.where(F.col("reject_reason").isNull()), holidays)
    forecaster = None
    if args.forecast_model:
        forecaster = make_forecaster(args.forecast_model.resolve(), holidays, args.forecast_horizon,
                                     f"file://{pred_out}")

    update_fn = make_update_fn(args.window_days * 48, args.min_history_days * 48,
                               args.std_floor, args.sustained_threshold, args.spike_threshold,
                               args.state_ttl_days)
    features = (valid
                .select(*PASS_THROUGH, "ts_sec")
                .withWatermark("ts", args.watermark)
                .groupBy("household_id")
                .applyInPandasWithState(update_fn, OUTPUT_SCHEMA, STATE_SCHEMA, "append",
                                        GroupStateTimeout.EventTimeTimeout))

    query = (features.writeStream
             .queryName("household_features")
             .foreachBatch(make_batch_writer(f"file://{out}", args.show_top, forecaster))
             .option("checkpointLocation", f"file://{ckpt}")
             .trigger(processingTime=args.trigger)
             .start())

    print(f"Streaming features from '{args.topic}' | output {out} | checkpoints {ckpt} | "
          f"Spark UI http://localhost:4040 | Ctrl+C to stop")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping ...")
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
