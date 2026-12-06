"""Forecast model inputs, shared by batch training and live stream scoring so both build them identically."""

from pyspark.sql import functions as F

from features import HALF_HOUR

REQUIRED = ["energy_kwh", "lag_1", "lag_2", "lag_48", "lag_336", "mean_2h", "mean_24h", "roll_mean", "roll_std"]
NUMERIC = REQUIRED + ["target_is_weekend", "target_is_holiday"]
CATEGORICAL = ["acorn_idx", "tariff_idx", "target_slot", "target_dow"]


def add_target_features(df, holidays, h):
    """Calendar features of the time being forecast: the reading at t predicts t + h half-hours."""
    target_holidays = holidays.select(F.col("date").alias("target_date"), F.col("is_holiday").alias("target_is_holiday"))
    return (df
            .withColumn("target_ts", F.timestamp_seconds(F.unix_timestamp("ts") + h * HALF_HOUR))
            .withColumn("target_slot", F.hour("target_ts") * 2 + (F.minute("target_ts") >= 30).cast("int"))
            .withColumn("target_dow", F.dayofweek("target_ts"))
            .withColumn("target_is_weekend", F.dayofweek("target_ts").isin(1, 7))
            .withColumn("target_date", F.to_date("target_ts"))
            .join(F.broadcast(target_holidays), on="target_date", how="left")
            .withColumn("target_is_holiday", F.coalesce("target_is_holiday", F.lit(False))))
