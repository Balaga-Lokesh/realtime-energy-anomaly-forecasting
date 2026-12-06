"""Per-household features computed from a household's recent reading history (pure Python/numpy, no Spark)."""

import math

import numpy as np

HALF_HOUR = 1800
SLOTS_PER_DAY = 48

FEATURE_COLUMNS = [
    "history_len", "lag_1", "lag_2", "lag_48", "lag_336", "mean_2h", "mean_24h",
    "roll_mean", "roll_std", "z_rolling", "slot_mean", "resid_std", "z_seasonal", "z_seasonal_log",
    "is_anomaly", "alert",
]


def _mean(values):
    return float(values.mean()) if len(values) else None


def _seasonal_z(slots, values, cur, x, std_floor):
    """(slot mean, residual spread, z) of x against the same half-hour slot, or None if history is too thin."""
    counts = np.bincount(slots, minlength=SLOTS_PER_DAY)
    slot_means = np.bincount(slots, weights=values, minlength=SLOTS_PER_DAY) / np.maximum(counts, 1)
    repeated = counts[slots] >= 2
    if counts[cur] < 2 or repeated.sum() < 2:
        return None
    resid_std = float((values - slot_means[slots])[repeated].std(ddof=1))
    return float(slot_means[cur]), resid_std, float((x - slot_means[cur]) / max(resid_std, std_floor))


def compute_features(hist, t, x, window_readings=336, min_history=144, std_floor=0.05,
                     sustained_threshold=4.0, spike_threshold=6.0, prev_z_log=None):
    """Features for a new reading x (kWh) at epoch second t, given hist = {epoch_second: kWh} of earlier readings.

    prev_z_log is the log-scale time-of-day z-score of the reading 30 minutes earlier (None if absent);
    it drives the 'sustained' alert.
    """
    start = t - window_readings * HALF_HOUR
    recent = [(k, v) for k, v in hist.items() if start <= k < t]
    ts = np.array([k for k, _ in recent], dtype=np.int64)
    e = np.array([v for _, v in recent], dtype=np.float64)
    n = len(e)

    f = dict.fromkeys(FEATURE_COLUMNS)
    f.update(
        history_len=n,
        lag_1=hist.get(t - HALF_HOUR),
        lag_2=hist.get(t - 2 * HALF_HOUR),
        lag_48=hist.get(t - 48 * HALF_HOUR),
        lag_336=hist.get(t - 336 * HALF_HOUR),
        mean_2h=_mean(e[ts >= t - 4 * HALF_HOUR]),
        mean_24h=_mean(e[ts >= t - 48 * HALF_HOUR]),
        is_anomaly=False,
    )

    if n >= 2:
        roll_mean, roll_std = e.mean(), e.std(ddof=1)
        f.update(roll_mean=float(roll_mean), roll_std=float(roll_std),
                 z_rolling=float((x - roll_mean) / max(roll_std, std_floor)))

    # Time-of-day z-score: compare against this household's usual usage at the same half-hour of day,
    # scaled by how much its readings normally deviate from their own time-of-day means.
    if n >= min_history:
        slots = (ts // HALF_HOUR) % SLOTS_PER_DAY
        cur = (t // HALF_HOUR) % SLOTS_PER_DAY
        raw = _seasonal_z(slots, e, cur, x, std_floor)
        if raw:
            f.update(slot_mean=raw[0], resid_std=raw[1], z_seasonal=raw[2])
            # Alert rule chosen in Step 11 on the log scale (tames the right skew of consumption):
            # a single half-hour above spike_threshold, or two in a row above sustained_threshold.
            z_log = _seasonal_z(slots, np.log1p(e), cur, math.log1p(x), std_floor)[2]
            alert = None
            if abs(z_log) > spike_threshold:
                alert = "spike"
            elif abs(z_log) > sustained_threshold and prev_z_log is not None and abs(prev_z_log) > sustained_threshold:
                alert = "sustained"
            f.update(z_seasonal_log=z_log, alert=alert, is_anomaly=alert is not None)
    return f
