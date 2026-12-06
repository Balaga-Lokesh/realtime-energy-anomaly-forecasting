"""Dashboard API over the streaming pipeline's outputs: live Parquet written by Spark, plus evaluation CSVs."""

import asyncio
import json
import os
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles

OUTPUT = Path(os.environ.get("BIGDATA_OUTPUT", Path.home() / "bigdata-output"))
LIVE_FEATURES = Path(os.environ.get("LIVE_FEATURES_DIR", OUTPUT / "live" / "features"))
LIVE_PREDICTIONS = Path(os.environ.get("LIVE_PREDICTIONS_DIR", OUTPUT / "live" / "predictions"))
RESULTS = Path(os.environ.get("RESULTS_DIR", OUTPUT / "results"))
FRONTEND_DIST = Path(os.environ.get("FRONTEND_DIST", Path(__file__).resolve().parents[1] / "frontend" / "dist"))
REFRESH_SECS = float(os.environ.get("REFRESH_SECS", "2"))

HOUR_MS = 3600 * 1000
HALF_HOUR_MS = HOUR_MS // 2
CHOSEN_RULE = "combined_log_2row4_or_spike6"
FEATURE_COLS = ["household_id", "ts", "energy_kwh", "acorn_group", "slot_mean", "z_seasonal_log", "alert", "event_time"]
PREDICTION_COLS = ["household_id", "ts", "target_ts", "predicted_kwh"]
TIME_COLS = {"ts", "target_ts", "event_time"}

# Measured with kafka-producer-perf-test, kafka-consumer-perf-test and replay.py; no script writes these to a CSV.
KAFKA_CAPACITY = [
    {"stage": "Kafka broker, write", "per_sec": 258799},
    {"stage": "Kafka broker, read", "per_sec": 328084},
    {"stage": "Python producer", "per_sec": 150784},
]


class ParquetTail:
    """A folder Spark keeps appending immutable Parquet files to; only files not seen before are read."""

    def __init__(self, path, columns):
        self.path, self.columns = Path(path), columns
        self.seen = set()
        self.df = self._empty()

    def _empty(self):
        return pd.DataFrame({c: pd.Series(dtype="int64" if c in TIME_COLS else "object") for c in self.columns})

    def _files(self):
        if not self.path.exists():
            return set()
        return {p for p in self.path.rglob("*.parquet")
                if not any(part.startswith(("_", ".")) for part in p.relative_to(self.path).parts)}

    def refresh(self):
        files = self._files()
        if self.seen - files:  # the folder was cleared, e.g. the stream restarted with --fresh
            self.seen, self.df = set(), self._empty()
        new = sorted(files - self.seen)
        if not new:
            return False
        try:
            dataset = ds.dataset([str(p) for p in new], format="parquet")
            part = dataset.to_table(columns=[c for c in self.columns if c in dataset.schema.names]).to_pandas()
        except (OSError, ValueError):
            return False  # a file vanished mid-read; try again on the next refresh
        for c in self.columns:
            if c not in part:
                part[c] = None
            elif c in TIME_COLS:
                part[c] = part[c].values.astype("datetime64[ms]").astype("int64")  # epoch ms, UTC
        part = part[self.columns]
        self.df = pd.concat([self.df, part], ignore_index=True) if len(self.df) else part
        self.seen.update(new)
        return True


class LiveData:
    def __init__(self):
        self.features = ParquetTail(LIVE_FEATURES, FEATURE_COLS)
        self.predictions = ParquetTail(LIVE_PREDICTIONS, PREDICTION_COLS)
        self.version = 0
        self.loaded = False  # becomes True once the files already on disk have been read

    def refresh(self):
        changed = [self.features.refresh(), self.predictions.refresh()]
        if any(changed) or not self.loaded:  # also tell browsers when the first read finishes, even if empty
            self.version += 1
        self.loaded = True

    def window(self, hours):
        """Readings in the last `hours` of simulated (reading) time, de-duplicated (Spark's sink is at-least-once)."""
        f = self.features.df
        latest = int(f["ts"].max())
        win = f[f["ts"] > latest - hours * HOUR_MS].drop_duplicates(["household_id", "ts"], keep="last")
        return win, latest

    def forecasts(self, since):
        p = self.predictions.df
        return (p[p["target_ts"] > since]
                .drop_duplicates(["household_id", "target_ts"], keep="last")[["household_id", "target_ts", "predicted_kwh"]])


DATA = LiveData()


def refresh_forever():
    while True:
        DATA.refresh()
        time.sleep(REFRESH_SECS)


@asynccontextmanager
async def lifespan(app):
    threading.Thread(target=refresh_forever, daemon=True).start()
    yield


app = FastAPI(title="Energy stream dashboard API", lifespan=lifespan)


def records(df):
    return json.loads(df.to_json(orient="records"))  # NaN -> null, numpy -> native types


def read_csv(name):
    path = RESULTS / name
    return records(pd.read_csv(path)) if path.exists() else None


def aggregate_wape(pairs, prediction_col):
    per_time = pairs.groupby("target_ts")[[prediction_col, "actual"]].sum()
    total = per_time["actual"].sum()
    return float((per_time[prediction_col] - per_time["actual"]).abs().sum() / total) if total else None


@app.get("/api/health")
def health():
    return {"version": DATA.version, "feature_rows": len(DATA.features.df),
            "prediction_rows": len(DATA.predictions.df), "features_dir": str(LIVE_FEATURES),
            "predictions_dir": str(LIVE_PREDICTIONS), "results_dir": str(RESULTS)}


@app.get("/api/overview")
def overview(hours: int = Query(48, ge=1, le=24 * 60)):
    f = DATA.features.df
    if not DATA.loaded:
        return {"status": "starting", "version": DATA.version, "readings": 0}
    if f.empty:
        return {"status": "waiting", "version": DATA.version, "readings": 0}
    win, latest = DATA.window(hours)
    now_ms = time.time() * 1000
    last_event = int(f["event_time"].max())
    alerts = win[win["alert"].notna()]

    # Forecast accuracy on this window: forecasts whose actual reading has arrived, same households on both sides.
    actual = win[["household_id", "ts", "energy_kwh"]]
    pairs = (DATA.forecasts(latest - hours * HOUR_MS)
             .merge(actual.rename(columns={"ts": "target_ts", "energy_kwh": "actual"}), on=["household_id", "target_ts"])
             .assign(prev_ts=lambda d: d["target_ts"] - HALF_HOUR_MS)
             .merge(actual.rename(columns={"ts": "prev_ts", "energy_kwh": "persistence"}), on=["household_id", "prev_ts"]))

    upcoming = DATA.forecasts(latest)
    next_forecast = None
    if not upcoming.empty:
        t = int(upcoming["target_ts"].min())
        nxt = upcoming[upcoming["target_ts"] == t]
        next_forecast = {"t": t, "kwh": round(float(nxt["predicted_kwh"].sum()), 2), "households": int(len(nxt))}

    return {
        "status": "live" if now_ms - last_event < 30_000 else "idle",
        "version": DATA.version,
        "latest_ts": latest,
        "half_hour_of_day": int((latest % (24 * HOUR_MS)) // HALF_HOUR_MS) + 1,
        "last_event_ms": last_event,
        "events_per_sec": round(float((f["event_time"] > now_ms - 30_000).sum()) / 30, 1),
        "readings": int(len(f)),
        "households": int(win["household_id"].nunique()),
        "alerts": {"spike": int((alerts["alert"] == "spike").sum()),
                   "sustained": int((alerts["alert"] == "sustained").sum())},
        "forecast": {"matched": int(len(pairs)),
                     "gbt_wape": aggregate_wape(pairs, "predicted_kwh") if len(pairs) else None,
                     "persistence_wape": aggregate_wape(pairs, "persistence") if len(pairs) else None},
        "next_forecast": next_forecast,
    }


@app.get("/api/demand")
def demand(hours: int = Query(48, ge=1, le=24 * 60)):
    if DATA.features.df.empty:
        return []
    win, latest = DATA.window(hours)
    actual = win.groupby("ts").agg(actual=("energy_kwh", "sum"), households=("household_id", "nunique"))
    # The newest half-hour can be split across two micro-batches; hide it until it is complete.
    if len(actual) > 3 and actual["households"].iloc[-1] < 0.9 * actual["households"].median():
        actual = actual.iloc[:-1]
    forecast = DATA.forecasts(latest - hours * HOUR_MS).groupby("target_ts")["predicted_kwh"].sum().rename("forecast")
    alerts = (win[win["alert"].notna()].groupby(["ts", "alert"]).size().unstack(fill_value=0)
              .reindex(columns=["spike", "sustained"], fill_value=0))
    series = actual[["actual"]].join(forecast, how="outer").join(alerts, how="left").sort_index()
    series[["spike", "sustained"]] = series[["spike", "sustained"]].fillna(0)
    series = series.round({"actual": 3, "forecast": 3})
    return records(series.reset_index(names="t"))


@app.get("/api/alerts")
def alerts(hours: int = Query(48, ge=1, le=24 * 60), limit: int = Query(50, ge=1, le=500)):
    if DATA.features.df.empty:
        return []
    win, _ = DATA.window(hours)
    a = win[win["alert"].notna()].sort_values(["ts", "z_seasonal_log"], ascending=[False, False]).head(limit)
    out = a.rename(columns={"ts": "t", "energy_kwh": "kwh", "slot_mean": "usual", "z_seasonal_log": "z",
                            "alert": "type", "acorn_group": "acorn"})
    return records(out[["household_id", "t", "kwh", "usual", "z", "type", "acorn"]].round({"kwh": 3, "usual": 3, "z": 2}))


@app.get("/api/households")
def households(hours: int = Query(48, ge=1, le=24 * 60)):
    if DATA.features.df.empty:
        return []
    win, _ = DATA.window(hours)
    g = win.groupby(["household_id", "acorn_group"], dropna=False).agg(
        spikes=("alert", lambda s: int((s == "spike").sum())),
        sustained=("alert", lambda s: int((s == "sustained").sum())),
        avg_kwh=("energy_kwh", "mean")).reset_index()
    g["alerts"] = g["spikes"] + g["sustained"]
    return records(g.rename(columns={"acorn_group": "acorn"}).sort_values(["alerts", "household_id"],
                                                                          ascending=[False, True]).round(3))


@app.get("/api/households/{household_id}")
def household(household_id: str, hours: int = Query(48, ge=1, le=24 * 60)):
    if DATA.features.df.empty:
        raise HTTPException(404, "No readings yet")
    win, _ = DATA.window(hours)
    h = win[win["household_id"] == household_id].sort_values("ts")
    if h.empty:
        raise HTTPException(404, f"No readings for {household_id} in the last {hours} hours")
    series = h.set_index("ts")[["energy_kwh", "slot_mean", "alert"]].rename(columns={"energy_kwh": "kwh", "slot_mean": "usual"})
    fc = DATA.forecasts(int(h["ts"].min()) - 1)
    fc = fc[fc["household_id"] == household_id].set_index("target_ts")["predicted_kwh"].rename("forecast")
    series = series.join(fc, how="outer").sort_index().round({"kwh": 3, "usual": 3, "forecast": 3})
    return {"household_id": household_id, "acorn": h["acorn_group"].iloc[-1],
            "spikes": int((h["alert"] == "spike").sum()), "sustained": int((h["alert"] == "sustained").sum()),
            "points": records(series.reset_index(names="t"))}


@app.get("/api/results/forecast")
def forecast_results():
    return {"metrics": read_csv("forecast_metrics.csv"), "weather": read_csv("forecast_metrics_weather.csv"),
            "live": read_csv("live_forecast_eval.csv"), "importance": read_csv("feature_importance.csv")}


@app.get("/api/results/anomaly")
def anomaly_results():
    return {"rules": read_csv("anomaly_eval.csv"), "chosen": CHOSEN_RULE}


@app.get("/api/results/clusters")
def cluster_results():
    return {"centres": read_csv("cluster_centres.csv"), "profiles": read_csv("cluster_profiles.csv"),
            "k_selection": read_csv("cluster_k_selection.csv")}


@app.get("/api/results/performance")
def performance_results():
    return {"throughput": read_csv("bench_throughput.csv"), "latency": read_csv("bench_latency.csv"),
            "kafka": KAFKA_CAPACITY}


@app.get("/api/stream")
async def stream():
    """Server-sent events: tells the browser when Spark has written new data, so it refetches only then."""
    async def events():
        sent = None
        while True:
            if DATA.version != sent:
                sent = DATA.version
                yield f"event: update\ndata: {json.dumps({'version': sent})}\n\n"
            else:
                yield ": keep-alive\n\n"
            await asyncio.sleep(REFRESH_SECS)

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


if FRONTEND_DIST.exists():
    app.mount("/", StaticFiles(directory=FRONTEND_DIST, html=True), name="dashboard")
