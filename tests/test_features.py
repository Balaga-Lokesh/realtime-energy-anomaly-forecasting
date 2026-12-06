import math
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "streaming"))

from features import HALF_HOUR, compute_features  # noqa: E402

T0 = 1_356_998_400  # 2013-01-01 00:00:00 UTC, a midnight so slot 0 lines up
DAY = 48 * HALF_HOUR


def daily_profile(slot):
    return 2.0 if 36 <= slot <= 41 else 0.2  # evening peak 18:00-21:00, low otherwise


def history(days, profile=daily_profile, noise=0.0):
    hist = {}
    for i in range(days * 48):
        t = T0 + i * HALF_HOUR
        hist[t] = profile(i % 48) + (noise if i % 2 else -noise)
    return hist


def test_lags_are_exact_lookups():
    hist = history(8)
    t = T0 + 8 * DAY
    f = compute_features(hist, t, 0.2)
    assert f["lag_1"] == hist[t - HALF_HOUR]
    assert f["lag_2"] == hist[t - 2 * HALF_HOUR]
    assert f["lag_48"] == hist[t - DAY]
    assert f["lag_336"] == hist[t - 7 * DAY]


def test_missing_lag_is_none():
    hist = history(8)
    t = T0 + 8 * DAY
    del hist[t - HALF_HOUR]
    assert compute_features(hist, t, 0.2)["lag_1"] is None


def test_history_limited_to_window():
    hist = history(10)
    f = compute_features(hist, T0 + 10 * DAY, 0.2)
    assert f["history_len"] == 336


def test_not_scored_before_min_history():
    hist = history(2)
    f = compute_features(hist, T0 + 2 * DAY, 5.0)
    assert f["z_seasonal"] is None
    assert f["is_anomaly"] is False


def test_normal_evening_peak_is_not_anomalous_but_rolling_z_is_high():
    hist = history(7, noise=0.05)
    t = T0 + 7 * DAY + 38 * HALF_HOUR  # 19:00, inside the usual peak
    f = compute_features(hist, t, 2.0)
    assert abs(f["z_seasonal"]) < 1.5
    assert f["z_rolling"] > 2  # the plain rolling z-score mistakes the daily peak for unusual usage
    assert f["is_anomaly"] is False


def test_spike_at_quiet_time_is_anomalous():
    hist = history(7, noise=0.05)
    t = T0 + 7 * DAY + 6 * HALF_HOUR  # 03:00, usually 0.2 kWh
    f = compute_features(hist, t, 2.5)
    assert f["slot_mean"] == pytest.approx(0.2, abs=0.06)
    assert f["z_seasonal"] > 3
    assert f["is_anomaly"] is True


def test_big_spike_raises_spike_alert():
    hist = history(7, noise=0.05)
    f = compute_features(hist, T0 + 7 * DAY + 6 * HALF_HOUR, 2.5)
    assert f["z_seasonal_log"] > 6
    assert f["alert"] == "spike"


def test_moderate_rise_alerts_only_when_sustained():
    # history() puts even slots at profile - noise and odd slots at profile + noise, each constant across days,
    # so the log-scale spread falls to the 0.05 floor and z_log = (log1p(x) - log1p(usual)) / 0.05.
    hist = history(7, noise=0.05)
    t1 = T0 + 7 * DAY + 6 * HALF_HOUR   # usual 0.15 kWh
    x1 = math.expm1(math.log1p(0.15) + 5 * 0.05)  # z_log = 5: above the sustained threshold, below the spike one
    first = compute_features(hist, t1, x1)
    assert first["z_seasonal_log"] == pytest.approx(5, abs=0.01)
    assert first["alert"] is None  # a single moderate reading is not enough

    hist[t1] = x1
    t2 = t1 + HALF_HOUR                 # usual 0.25 kWh
    x2 = math.expm1(math.log1p(0.25) + 5 * 0.05)
    second = compute_features(hist, t2, x2, prev_z_log=first["z_seasonal_log"])
    assert second["alert"] == "sustained"
    assert second["is_anomaly"] is True
    assert compute_features(hist, t2, x2)["alert"] is None  # no previous elevated reading -> no alert


def test_std_floor_prevents_huge_z_for_constant_household():
    hist = history(7, profile=lambda s: 0.1)
    f = compute_features(hist, T0 + 7 * DAY, 0.15, std_floor=0.05)
    assert f["resid_std"] == 0
    assert f["z_seasonal"] == pytest.approx(1.0)
    assert f["is_anomaly"] is False
