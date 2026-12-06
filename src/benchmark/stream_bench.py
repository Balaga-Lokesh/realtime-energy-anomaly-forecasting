"""Streaming performance benchmarks: throughput scaling (data size, cores) and end-to-end latency (batch interval, load)."""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
STREAMING_DIR = PROJECT_ROOT / "src" / "streaming"
REPLAY = PROJECT_ROOT / "src" / "producer" / "replay.py"
RESULTS_DIR = Path.home() / "bigdata-output" / "results"
BOOTSTRAP = "localhost:9092"
sys.path.insert(0, str(STREAMING_DIR))


def build_spark(cores, shuffle_partitions, app):
    # Python workers import features.py; they inherit PYTHONPATH from the Spark JVM.
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(STREAMING_DIR), os.environ.get("PYTHONPATH")) if p)
    from pyspark.sql import SparkSession
    from ingest_stream import KAFKA_PACKAGE
    spark = (SparkSession.builder.master(f"local[{cores}]").appName(app)
             .config("spark.jars.packages", KAFKA_PACKAGE)
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.driver.memory", "4g")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def build_stream(spark, topic, pipeline, starting_offsets):
    """The same transformations as the production jobs: 'ingest' = Step 8, 'features' = Step 9 (stateful)."""
    from pyspark.sql import functions as F
    from pyspark.sql.streaming.state import GroupStateTimeout
    from features_stream import (OUTPUT_SCHEMA, PASS_THROUGH, STATE_SCHEMA, add_time_features, load_holidays,
                                 make_update_fn)
    from ingest_stream import add_reject_reason, demand_windows, parse_events, read_kafka

    events = add_reject_reason(parse_events(read_kafka(spark, BOOTSTRAP, topic, starting_offsets)))
    valid = events.where(F.col("reject_reason").isNull())
    if pipeline == "ingest":
        return demand_windows(valid, "1 hour", "1 hour")
    return (add_time_features(valid, load_holidays(spark))
            .select(*PASS_THROUGH, "ts_sec")
            .withWatermark("ts", "1 hour")
            .groupBy("household_id")
            .applyInPandasWithState(make_update_fn(7 * 48, 3 * 48, 0.05, 4.0, 6.0, 7), OUTPUT_SCHEMA, STATE_SCHEMA,
                                    "append", GroupStateTimeout.EventTimeTimeout))


def progress_dicts(query):
    out = []
    for p in query.recentProgress:
        out.append(p if isinstance(p, dict) else json.loads(p.json))
    return out


# ---------- throughput: process a fixed Kafka backlog as fast as possible ----------

def run_throughput(args):
    spark = build_spark(args.cores, args.shuffle_partitions, f"bench-{args.pipeline}-{args.cores}c")
    df = build_stream(spark, args.topic, args.pipeline, "earliest")
    with tempfile.TemporaryDirectory() as ckpt:
        started = time.time()
        query = (df.writeStream.format("noop").outputMode("append")
                 .option("checkpointLocation", f"file://{ckpt}")
                 .trigger(availableNow=True).start())
        query.awaitTermination()
        wall = time.time() - started
        progress = progress_dicts(query)
    rows = sum(p["numInputRows"] for p in progress)
    exec_secs = sum(p["durationMs"].get("triggerExecution", 0) for p in progress) / 1000
    print("RESULT " + json.dumps({
        "topic": args.topic, "pipeline": args.pipeline, "cores": args.cores, "rows": rows,
        "batches": sum(1 for p in progress if p["numInputRows"]), "wall_secs": round(wall, 2),
        "processing_secs": round(exec_secs, 2), "rows_per_sec": round(rows / exec_secs) if exec_secs else None,
    }))
    spark.stop()


def run_matrix(args):
    configs = [(f"{args.topic_prefix}-b{b}", p, args.base_cores) for b in args.blocks for p in ("ingest", "features")]
    top = f"{args.topic_prefix}-b{max(args.blocks)}"
    configs += [(top, p, c) for c in args.cores if c != args.base_cores for p in ("ingest", "features")]

    results = []
    for i, (topic, pipeline, cores) in enumerate(configs, 1):
        cmd = [sys.executable, __file__, "throughput", "--topic", topic, "--pipeline", pipeline,
               "--cores", str(cores), "--shuffle-partitions", str(args.shuffle_partitions)]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        line = next((l for l in proc.stdout.splitlines() if l.startswith("RESULT ")), None)
        if line is None:
            print(f"[{i}/{len(configs)}] {topic} {pipeline} {cores} cores FAILED:\n{proc.stderr[-3000:]}")
            continue
        r = json.loads(line[len("RESULT "):])
        r["blocks"] = int(topic.rsplit("-b", 1)[1])
        results.append(r)
        print(f"[{i}/{len(configs)}] {pipeline:8s} blocks={r['blocks']} cores={cores:2d}: {r['rows']:,} rows in "
              f"{r['processing_secs']}s processing ({r['wall_secs']}s wall) -> {r['rows_per_sec']:,} rows/s")

    table = pd.DataFrame(results)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    table.to_csv(RESULTS_DIR / "bench_throughput.csv", index=False)
    cols = ["pipeline", "blocks", "cores", "rows", "batches", "processing_secs", "wall_secs", "rows_per_sec"]

    print(f"\n=== Data scaling ({args.base_cores} cores): more households -> more rows ===")
    data = table[table["cores"] == args.base_cores].sort_values(["pipeline", "blocks"])
    print(data[cols].to_string(index=False))

    print(f"\n=== Core scaling ({max(args.blocks)} blocks): speedup vs 1 core, efficiency = speedup / cores ===")
    cs = table[table["blocks"] == max(args.blocks)].sort_values(["pipeline", "cores"]).copy()
    base = cs[cs["cores"] == min(cs["cores"])].set_index("pipeline")["rows_per_sec"]
    cs["speedup"] = (cs["rows_per_sec"] / cs["pipeline"].map(base)).round(2)
    cs["efficiency"] = (cs["speedup"] / (cs["cores"] / min(cs["cores"]))).round(2)
    print(cs[cols + ["speedup", "efficiency"]].to_string(index=False))
    print(f"\nSaved {RESULTS_DIR / 'bench_throughput.csv'}")


# ---------- latency: live paced producer, measure producer-send -> features-computed ----------

def latency_once(spark, args, blocks, trigger):
    from pyspark.sql import functions as F

    latencies, batch_secs = [], []

    def on_batch(df, batch_id):
        t0 = time.time()
        df = df.persist()
        n = df.count()  # forces the stateful feature computation for this micro-batch
        done = time.time()
        if n:
            sent = [r[0] for r in df.select(F.unix_micros("event_time")).collect()]
            latencies.extend(done - s / 1e6 for s in sent)
            batch_secs.append(done - t0)
        df.unpersist()

    df = build_stream(spark, args.topic, "features", "latest")
    with tempfile.TemporaryDirectory() as ckpt:
        query = (df.writeStream.foreachBatch(on_batch)
                 .option("checkpointLocation", f"file://{ckpt}")
                 .trigger(processingTime=f"{trigger} seconds").start())
        deadline = time.time() + 120
        while query.lastProgress is None and time.time() < deadline:  # first batch fixes the 'latest' offsets
            time.sleep(0.5)

        block_names = [f"block_{i}" for i in range(blocks)]
        cmd = [sys.executable, str(REPLAY), "--topic", args.topic, "--blocks", *block_names,
               "--start", args.start, "--end", args.end, "--speedup", str(args.speedup)]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        done_line = next((l for l in reversed(proc.stdout.splitlines()) if l.startswith("Done:")), "")
        m = re.search(r"sent ([\d,]+).*\| ([\d.]+)s \| ([\d,]+) events/s", done_line)
        sent, send_secs, send_rate = (int(m.group(1).replace(",", "")), float(m.group(2)),
                                      int(m.group(3).replace(",", ""))) if m else (0, 0.0, 0)

        deadline = time.time() + 60
        while len(latencies) < sent and time.time() < deadline:  # let the stream drain what was sent
            time.sleep(0.5)
        query.stop()

    lat = np.array(latencies) if latencies else np.array([np.nan])
    return {"blocks": blocks, "trigger_secs": trigger, "events_sent": sent, "events_processed": len(latencies),
            "send_rate_per_sec": send_rate, "send_secs": send_secs, "batches": len(batch_secs),
            "mean_batch_secs": round(float(np.mean(batch_secs)), 2) if batch_secs else None,
            "max_batch_secs": round(float(np.max(batch_secs)), 2) if batch_secs else None,
            "latency_p50": round(float(np.percentile(lat, 50)), 2),
            "latency_p95": round(float(np.percentile(lat, 95)), 2),
            "latency_max": round(float(np.max(lat)), 2)}


def run_latency(args):
    spark = build_spark(args.cores, args.shuffle_partitions, "bench-latency")
    results = []
    for blocks in args.loads:
        for trigger in args.triggers:
            r = latency_once(spark, args, blocks, trigger)
            results.append(r)
            print(f"blocks={blocks} trigger={trigger}s: {r['events_processed']:,}/{r['events_sent']:,} events at "
                  f"{r['send_rate_per_sec']:,}/s | latency p50 {r['latency_p50']}s p95 {r['latency_p95']}s "
                  f"max {r['latency_max']}s | batch mean {r['mean_batch_secs']}s max {r['max_batch_secs']}s")
    spark.stop()
    table = pd.DataFrame(results)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    table.to_csv(RESULTS_DIR / "bench_latency.csv", index=False)
    print("\n=== End-to-end latency: producer send -> features computed in Spark ===")
    print(table.to_string(index=False))
    print(f"\nSaved {RESULTS_DIR / 'bench_latency.csv'}")


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="mode", required=True)

    t = sub.add_parser("throughput", help="one run over a pre-loaded topic (used by 'matrix')")
    t.add_argument("--topic", required=True)
    t.add_argument("--pipeline", choices=["ingest", "features"], required=True)
    t.add_argument("--cores", type=int, default=8)
    t.add_argument("--shuffle-partitions", type=int, default=16)

    m = sub.add_parser("matrix", help="throughput vs data size and vs cores")
    m.add_argument("--topic-prefix", default="energy-bench")
    m.add_argument("--blocks", type=int, nargs="+", default=[1, 2, 4, 8])
    m.add_argument("--cores", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    m.add_argument("--base-cores", type=int, default=8)
    m.add_argument("--shuffle-partitions", type=int, default=16)

    lat = sub.add_parser("latency", help="live paced stream: latency vs batch interval and load")
    lat.add_argument("--topic", default="energy-bench-live")
    lat.add_argument("--loads", type=int, nargs="+", default=[1, 8], help="number of blocks replayed live")
    lat.add_argument("--triggers", type=int, nargs="+", default=[1, 2, 5, 10], help="batch intervals in seconds")
    lat.add_argument("--start", default="2013-02-01")
    lat.add_argument("--end", default="2013-02-09")
    lat.add_argument("--speedup", type=float, default=18000, help="18000 = 10 half-hour ticks per second")
    lat.add_argument("--cores", type=int, default=8)
    lat.add_argument("--shuffle-partitions", type=int, default=16)
    return p.parse_args()


if __name__ == "__main__":
    a = parse_args()
    {"throughput": run_throughput, "matrix": run_matrix, "latency": run_latency}[a.mode](a)
