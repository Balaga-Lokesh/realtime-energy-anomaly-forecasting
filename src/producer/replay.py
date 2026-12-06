"""Replay real London smart-meter half-hourly readings into Kafka as a live-timed event stream."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
BLOCK_DIR = RAW_DIR / "halfhourly_dataset" / "halfhourly_dataset"
HOUSEHOLDS_CSV = RAW_DIR / "informations_households.csv"


def load_households(path=HOUSEHOLDS_CSV):
    df = pd.read_csv(path, usecols=["LCLid", "stdorToU", "Acorn_grouped"], dtype=str)
    return df.rename(columns={"LCLid": "household_id", "stdorToU": "tariff_type", "Acorn_grouped": "acorn_group"})


def load_block(path):
    df = pd.read_csv(path, dtype=str)
    df.columns = ["household_id", "tstp", "energy_raw"]
    # The 7-digit fractional suffix (".0000000") is not parseable by strptime, so cut to seconds.
    ts = pd.to_datetime(df["tstp"].str.slice(0, 19), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    # Energy is a space-padded string; "Null" becomes NaN and is sent as null so Spark's validation stage handles it.
    energy = pd.to_numeric(df["energy_raw"].str.strip(), errors="coerce")
    return pd.DataFrame({
        "household_id": df["household_id"].str.strip(),
        "timestamp": ts,
        "energy_kwh": energy,
        "source_block": path.stem,
    })


def load_readings(blocks, start=None, end=None):
    frames, bad_ts = [], 0
    for b in blocks:  # filter each block as it is loaded, so many blocks don't all sit in memory at once
        block = load_block(BLOCK_DIR / f"{b}.csv")
        bad_ts += int(block["timestamp"].isna().sum())
        block = block.dropna(subset=["timestamp"])
        if start:
            block = block[block["timestamp"] >= pd.Timestamp(start)]
        if end:
            block = block[block["timestamp"] < pd.Timestamp(end)]
        frames.append(block)
    df = pd.concat(frames, ignore_index=True)
    df = df.merge(load_households(), on="household_id", how="left")
    # Source files are ordered by household; a live feed must be ordered by time across all households.
    df = df.sort_values("timestamp", kind="stable").reset_index(drop=True)
    df["ts_str"] = df["timestamp"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    for col in ["energy_kwh", "acorn_group", "tariff_type"]:
        df[col] = df[col].astype(object).where(df[col].notna(), None)
    return df, bad_ts


def to_event(row):
    return {
        "household_id": row.household_id,
        "timestamp": row.ts_str,
        "energy_kwh": row.energy_kwh,
        "acorn_group": row.acorn_group,
        "tariff_type": row.tariff_type,
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "source_block": row.source_block,
    }


class DeliveryStats:
    def __init__(self):
        self.sent = 0
        self.delivered = 0
        self.failed = 0

    def on_delivery(self, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            if self.failed <= 5:
                print(f"  delivery failed: {err}")


def make_producer(bootstrap):
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,  # retries cannot create duplicate events
        "acks": "all",
        "linger.ms": 20,
        "compression.type": "lz4",
    })


def send(producer, topic, event, stats):
    key = event["household_id"].encode()
    value = json.dumps(event, separators=(",", ":")).encode()
    while True:
        try:
            producer.produce(topic, key=key, value=value, on_delivery=stats.on_delivery)
            stats.sent += 1
            return
        except BufferError:
            producer.poll(0.1)


def wait(producer, seconds):
    # Sleep via poll() so delivery callbacks keep being served during the pause.
    deadline = time.monotonic() + seconds
    while (remaining := deadline - time.monotonic()) > 0:
        producer.poll(remaining)


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--blocks", nargs="+", default=["block_0"], help="block files to replay, e.g. block_0 block_1")
    p.add_argument("--start", help="first reading date to replay, inclusive (YYYY-MM-DD)")
    p.add_argument("--end", help="last reading date to replay, exclusive (YYYY-MM-DD)")
    p.add_argument("--speedup", type=float, default=1800,
                   help="simulated seconds per real second; 1800 = one half-hour tick per second, 0 = as fast as possible")
    p.add_argument("--max-sleep", type=float, default=2.0, help="cap on any single pause, so data gaps don't stall the stream")
    p.add_argument("--limit", type=int, help="stop after this many events")
    p.add_argument("--topic", default="energy-readings")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--dry-run", action="store_true", help="print the first 5 events instead of sending to Kafka")
    return p.parse_args()


def main():
    args = parse_args()

    print(f"Loading {args.blocks} from {BLOCK_DIR} ...")
    df, bad_ts = load_readings(args.blocks, args.start, args.end)
    if df.empty:
        print("No readings in the selected range.")
        return
    null_energy = int(df["energy_kwh"].isna().sum())
    print(f"  {len(df):,} readings | {df['household_id'].nunique()} households | "
          f"{df['timestamp'].min()} -> {df['timestamp'].max()}")
    print(f"  dropped {bad_ts} unparseable timestamps | {null_energy} null energy readings kept for Spark validation")

    if args.dry_run:
        for row in df.head(5).itertuples(index=False):
            print(json.dumps(to_event(row)))
        return

    producer = make_producer(args.bootstrap)
    stats = DeliveryStats()
    started = last_report = time.monotonic()
    prev_ts = None
    print(f"Replaying to topic '{args.topic}' at speedup {args.speedup:g} (Ctrl+C to stop) ...")

    try:
        for row in df.itertuples(index=False):
            if args.speedup > 0 and prev_ts is not None and row.timestamp != prev_ts:
                gap = (row.timestamp - prev_ts).total_seconds() / args.speedup
                wait(producer, min(gap, args.max_sleep))
            prev_ts = row.timestamp

            send(producer, args.topic, to_event(row), stats)
            producer.poll(0)

            now = time.monotonic()
            if now - last_report >= 5:
                rate = stats.sent / (now - started)
                print(f"  sent {stats.sent:,} | delivered {stats.delivered:,} | failed {stats.failed} | "
                      f"{rate:,.0f} events/s | simulated time {row.ts_str}")
                last_report = now
            if args.limit and stats.sent >= args.limit:
                break
    except KeyboardInterrupt:
        print("\nStopping ...")
    finally:
        producer.flush(30)
        elapsed = time.monotonic() - started
        print(f"Done: sent {stats.sent:,} | delivered {stats.delivered:,} | failed {stats.failed} | "
              f"{elapsed:.1f}s | {stats.sent / max(elapsed, 1e-9):,.0f} events/s")


if __name__ == "__main__":
    main()
