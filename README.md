# Real-Time Energy Consumption Anomaly Detection and Forecasting

**Apache Kafka · Spark Structured Streaming · Spark MLlib**. CSE412 Big Data and Large-Scale Computing, Indian Institute of Information Technology Kottayam.

Real half-hourly smart-meter readings from London households are replayed as a live stream into **Apache Kafka**. **Spark Structured Streaming** validates them, keeps a seven-day history for every household, computes features and raises anomaly alerts, while a **Spark MLlib** gradient-boosted tree model forecasts each household 30 minutes ahead inside the stream. A FastAPI + React dashboard shows everything live. The whole system runs with Docker Compose.

This README explains how to reproduce the work step by step. The design decisions and every measured result are documented in [PROJECT_LOG.md](PROJECT_LOG.md) (also as [PROJECT_LOG.pdf](PROJECT_LOG.pdf)).

## Contents

1. [What the system does](#1-what-the-system-does)
2. [Repository layout](#2-repository-layout)
3. [Choose how to run it](#3-choose-how-to-run-it)
4. [Get the dataset (needed for both options)](#4-get-the-dataset-needed-for-both-options)
5. [Option A: Run the demo with Docker](#5-option-a-run-the-demo-with-docker)
6. [Option B: Reproduce all experiments on Linux / WSL](#6-option-b-reproduce-all-experiments-on-linux--wsl)
7. [Configuration reference](#7-configuration-reference)
8. [Troubleshooting](#8-troubleshooting)

---

## 1. What the system does

```
London smart-meter CSVs (real data, 2011-2014)
   |  replay.py: clean format, sort by time, replay at a chosen speed
   v
Kafka topic (8 partitions, key = household id, JSON events)
   |
   v
Spark Structured Streaming (src/streaming/features_stream.py)
   |  parse + validate (reject null / negative / off-schedule readings)
   |  calendar features + bank-holiday join
   |  per-household state: last 7 days of readings
   |  features: lags, rolling means, time-of-day z-scores
   |  alerts: "spike" / "sustained" (two-tier rule)
   |  MLlib GBT model: forecast each household 30 min ahead
   v
Parquet output (features, alerts, forecasts)
   v
FastAPI (server-sent events)  ->  React dashboard (live)

Offline Spark MLlib jobs: forecast.py (train/evaluate models), cluster.py (K-means daily shapes),
anomaly_eval.py (alert-rule evaluation), stream_bench.py (throughput and latency benchmarks)
```

**Key results** (details in [PROJECT_LOG.md](PROJECT_LOG.md), Decisions 11–15):

| Question | Result |
|---|---|
| Forecast error for total demand, 30 min ahead, scored live on Jan–Feb 2014 | **6.89%** WAPE, vs 8.72% for "repeat the last reading" (21% better) |
| Alert rule quality (600 injected anomalies) | ~1 false alert per household every 6 days; detects 55% of +1 kWh two-hour increases and 64% of +2 kWh spikes |
| Slowest stage | Per-household Spark features, ~22,000 readings/s (Kafka ~259,000/s) |
| End-to-end latency | Median 1.86 s at ~3,700 readings/s (the half-hourly load of ~6.7 million meters) |
| Reproducibility | The Docker run reproduced the development run's counts and alerts exactly |

## 2. Repository layout

```
├── src/
│   ├── producer/replay.py          Kafka producer: replays the CSVs as a live stream
│   ├── streaming/
│   │   ├── ingest_stream.py        Spark job: Kafka source, parsing, validation, event-time windows
│   │   ├── features_stream.py      Spark job: per-household state, features, alerts, live forecasts
│   │   ├── features.py             Feature and alert logic (pure Python, unit-tested)
│   │   └── forecast_features.py    Model inputs shared by training and live scoring
│   ├── ml/
│   │   ├── forecast.py             Train and evaluate forecasting models (MLlib)
│   │   └── cluster.py              K-means daily-shape clustering (MLlib)
│   ├── analysis/
│   │   ├── anomaly_eval.py         Alert-rule evaluation with injected anomalies
│   │   ├── live_forecast_eval.py   Accuracy of forecasts made live by the stream
│   │   └── feature_summary.py      Summary of the feature output
│   └── benchmark/stream_bench.py   Throughput, scalability and latency benchmarks
├── tests/test_features.py          Unit tests for the feature and alert logic
├── dashboard/
│   ├── backend/app.py              FastAPI API (reads Spark's Parquet output, pushes updates)
│   └── frontend/                   React + Vite dashboard
├── docker/                         Dockerfiles (Spark/producer image, dashboard image)
├── docker-compose.yml              Kafka, topic set-up, Spark stream, producer, dashboard
├── output/                         Trained models and result CSVs (used by Docker)
├── data/raw/                       Dataset (not included; see section 4)
├── requirements.txt                Python dependencies
└── PROJECT_LOG.md / .pdf           Full project log: decisions, results, glossary
```

## 3. Choose how to run it

| | **Option A: Docker** | **Option B: Full reproduction** |
|---|---|---|
| Purpose | Run the live pipeline and dashboard (the demo) | Re-run every experiment: training, evaluation, benchmarks |
| Needs | Docker Desktop, the dataset, `output/` (included) | Linux or WSL 2, Java, Python, Kafka, the dataset |
| Time | ~15 minutes (first build ~3–10 min) | Several hours in total |

Both options need the dataset first (section 4).

## 4. Get the dataset (needed for both options)

The data are the **London Smart Meters** dataset (UK Power Networks, Low Carbon London project, Nov 2011 – Feb 2014), in the reorganised form published on Kaggle.

1. Download `archive.zip` (~1.2 GB) from Kaggle: <https://www.kaggle.com/datasets/jeanmidev/smart-meters-in-london>. A free Kaggle account is needed. With the Kaggle command-line tool, this works instead:
   ```bash
   kaggle datasets download -d jeanmidev/smart-meters-in-london
   ```
2. Put `archive.zip` in the project's `data/` folder.
3. Extract only the files the project uses (about 7.4 GB) into `data/raw/`. From the project folder in Linux / WSL:
   ```bash
   unzip data/archive.zip "halfhourly_dataset/*" informations_households.csv uk_bank_holidays.csv weather_hourly_darksky.csv acorn_details.csv weather_daily_darksky.csv -d data/raw
   ```
   On Windows you can instead open the zip in Explorer and copy the same items into `data\raw\`.

The result must look like this (112 block files):
```
data/raw/halfhourly_dataset/halfhourly_dataset/block_0.csv ... block_111.csv
data/raw/informations_households.csv
data/raw/uk_bank_holidays.csv
data/raw/weather_hourly_darksky.csv
```

The other folders in the archive (`daily_dataset`, `hhblock_dataset`) are re-aggregations of the same data and are not needed.

## 5. Option A: Run the demo with Docker

**Requirements:** Docker Desktop (Windows or macOS) or Docker Engine with Compose v2 (Linux), with at least **8 GB of memory** available to Docker, about 15 GB of free disk space, and an internet connection for the first build. The trained models and result files are already in `output/models` and `output/results`.

**Ports used:** dashboard **8080**, Kafka **29092**, Spark UI **4050**.

### 5.1 Start the pipeline

From the project folder (PowerShell on Windows, or a terminal on Linux/macOS):

```bash
docker compose up -d --build
```

This builds two images and starts:

| Service | What it runs |
|---|---|
| `kafka` | Apache Kafka 4.3.1, single broker, KRaft mode |
| `kafka-init` | Creates the topic `energy-live` (8 partitions), then exits |
| `spark-stream` | `features_stream.py` with the live GBT forecast model |
| `dashboard` | FastAPI backend serving the built React dashboard |

Check that everything is up:

```bash
docker compose ps
```

`kafka` should be **healthy**, `spark-stream` and `dashboard` **running**, and `kafka-init` should have **exited (0)**.

### 5.2 Open the dashboard

Open <http://localhost:8080>. Until data arrive, it says it is waiting for the first readings.

### 5.3 Replay data into Kafka

Households need **7 days of history** before forecasts start, so first send a week at full speed (warm-up):

```bash
docker compose run --rm producer --start 2014-02-01 --end 2014-02-09 --speedup 0
```

Then replay three days at live pace. One simulated half-hour arrives every second, so one day takes about 48 seconds; watch the dashboard while it runs:

```bash
docker compose run --rm producer --start 2014-02-09 --end 2014-02-12
```

The header turns **Live**, the clock and the demand trace advance, alerts appear in the feed, and the "readings processed" counter increases. Expected final state: clock at **23:30 on Tue 11 Feb 2014**, **22,654** readings processed, total-demand forecast error of about **6.7%** against about **9.1%** for repeating the last reading.

### 5.4 Watch the Spark job (optional)

```bash
docker compose logs -f spark-stream
```

Each micro-batch prints a `[features]` line, the alerts it raised, and `[forecast]` lines comparing forecast and actual total demand. The Spark UI is at <http://localhost:4050>.

### 5.5 Stop

```bash
docker compose down
```

This keeps the stream's state and output in Docker volumes. To start again from scratch, run `docker compose down -v` instead.

## 6. Option B: Reproduce all experiments on Linux / WSL

All experiments were run on Ubuntu under WSL 2 (Windows 11). Any recent Ubuntu or Debian works the same way. Run the steps **in order**: later steps use the output of earlier ones.

Throughout, terminals are referred to as **T1** (Kafka), **T2** (Spark job) and **T3** (producer and batch jobs). Every Python command assumes you are in the project folder with the virtual environment activated (6.1.4).

### 6.1 Install the prerequisites

**6.1.1 Java** (Spark needs Java 17 or 21):
```bash
sudo apt update && sudo apt install -y openjdk-17-jdk
```

**6.1.2 Python** 3.12 or newer, with `venv` and `pip`:
```bash
sudo apt install -y python3 python3-venv python3-pip
```

**6.1.3 Create the virtual environment** (once):
```bash
python3 -m venv ~/venvs/bigdata
```

**6.1.4 Activate it** (in every new terminal) and go to the project folder:
```bash
source ~/venvs/bigdata/bin/activate && cd /path/to/Big-data_Project
```

**6.1.5 Install the Python packages** (PySpark 4.2.0 includes Spark itself, so no separate Spark download is needed):
```bash
pip install -r requirements.txt
```

**6.1.6 Check that Spark runs:**
```bash
python -c "from pyspark.sql import SparkSession; s=SparkSession.builder.master('local[*]').getOrCreate(); print('Spark', s.version, s.range(10).count()); s.stop()"
```
Expected: `Spark 4.2.0 10`. Warnings about native Hadoop libraries are normal.

**6.1.7 Run the unit tests:**
```bash
python -m pytest tests -q
```
Expected: `9 passed`.

### 6.2 Install and start Kafka 4.3.1 (KRaft mode)

**6.2.1 Download and extract** (into your home folder):
```bash
cd ~ && wget https://dlcdn.apache.org/kafka/4.3.1/kafka_2.13-4.3.1.tgz && tar -xzf kafka_2.13-4.3.1.tgz && mv kafka_2.13-4.3.1 kafka
```
If this version is no longer on the mirror, use <https://archive.apache.org/dist/kafka/4.3.1/kafka_2.13-4.3.1.tgz>.

**6.2.2 Keep Kafka's data outside `/tmp`:**
```bash
sed -i "s|^log.dirs=.*|log.dirs=$HOME/kafka-data|" ~/kafka/config/server.properties
```

**6.2.3 Format the storage** (once only; running it again erases Kafka's data):
```bash
cd ~/kafka && bin/kafka-storage.sh format --standalone -t "$(bin/kafka-storage.sh random-uuid)" -c config/server.properties
```

**6.2.4 Start the broker in T1** and leave it running:
```bash
cd ~/kafka && bin/kafka-server-start.sh config/server.properties
```

**6.2.5 Create the topics** (in another terminal):
```bash
for t in energy-readings energy-live; do ~/kafka/bin/kafka-topics.sh --create --topic $t --partitions 8 --replication-factor 1 --config retention.ms=604800000 --bootstrap-server localhost:9092; done
```

### 6.3 Check the producer

Print five events without sending anything:
```bash
python src/producer/replay.py --dry-run
```
Expected: 1,222,670 readings from 50 households (2011-12-03 to 2014-02-28) and five JSON events.

### 6.4 Build the training data: replay 2013 through the stream

The forecasting models are trained on features produced by **the same streaming job** that later scores live data. All of 2013 is replayed at full speed.

**T2, start the stream first** (it writes to the training folder `~/bigdata-output/features`):
```bash
python src/streaming/features_stream.py --topic energy-readings --output-dir ~/bigdata-output/features --checkpoint-dir ~/spark-checkpoints/backfill --predictions-dir ~/bigdata-output/predictions --show-top 0 --fresh
```

`--fresh` deletes this job's previous checkpoints and outputs, including any earlier training data in `~/bigdata-output/features`; leave it out to keep existing results.

**T3, once T2 prints `Streaming features from ...`**, replay 2013:
```bash
python src/producer/replay.py --topic energy-readings --start 2013-01-01 --end 2014-01-01 --speedup 0
```

Wait until the `[features]` lines in T2 reach `2013-12-31 23:30:00` and stop appearing, then stop T2 with `Ctrl+C`. Start the stream **before** the producer, and do not use `--max-offsets-per-trigger` here: with an existing backlog, uneven partitions can fall behind the one-hour watermark and Spark would silently drop their readings.

Check the result:
```bash
python src/analysis/feature_summary.py
```
It prints the number of feature rows, households and scored readings, and anomaly rates by threshold.

### 6.5 Train and evaluate the forecasting models

```bash
python src/ml/forecast.py
```
This trains linear regression, random forest and GBT for horizons of 30–120 minutes on January–September 2013, evaluates them against three baselines on October–December 2013 (~15–25 minutes), saves the models to `~/bigdata-output/models/` and writes `forecast_metrics.csv` and `feature_importance.csv` to `~/bigdata-output/results/`. Expected aggregate WAPE for GBT 30 minutes ahead: about **7.2%** (persistence 8.7%).

The weather experiment (GBT only):
```bash
python src/ml/forecast.py --weather --models gbt
```

### 6.6 Daily-shape clustering

```bash
python src/ml/cluster.py
```
Expected: silhouette is highest at **k = 2**; about **1.00%** of test household-days are flagged as unusual shapes. Writes `cluster_*.csv` to the results folder and the model to `~/bigdata-output/models/shape_kmeans`.

Run this **before** step 6.8, which adds 2014 data to the same folder.

### 6.7 Evaluate the alert rules with injected anomalies

```bash
python src/analysis/anomaly_eval.py
```
Injects 600 anomalies into October–December 2013 and evaluates every rule (a few minutes). Expected for the chosen rule `combined_log_2row4_or_spike6`: **0.169** false alerts per household per day, 55% of +1 kWh two-hour increases and 64% of +2 kWh spikes detected. Writes `anomaly_eval.csv`.

### 6.8 Score forecasts live on unseen data (January–February 2014)

**T2:** restart the stream from the same checkpoint, now with the trained model:
```bash
python src/streaming/features_stream.py --topic energy-readings --output-dir ~/bigdata-output/features --checkpoint-dir ~/spark-checkpoints/backfill --predictions-dir ~/bigdata-output/predictions --show-top 0 --forecast-model ~/bigdata-output/models/forecast_h1_gbt
```

**T3:** replay January and February 2014:
```bash
python src/producer/replay.py --topic energy-readings --start 2014-01-01 --end 2014-03-01 --speedup 0
```

When T2 reaches `2014-02-27`, stop it with `Ctrl+C`, then measure the accuracy of the forecasts the stream made:
```bash
python src/analysis/live_forecast_eval.py
```
Expected: aggregate WAPE about **6.9%** for the live GBT model against about **8.7%** for persistence, plus a per-day table. Writes `live_forecast_eval.csv`.

### 6.9 Validation and time-window job (optional)

`ingest_stream.py` demonstrates parsing, validation and one-hour event-time windows with a watermark on their own:
```bash
python src/streaming/ingest_stream.py --topic energy-readings --fresh
```
Each micro-batch prints a `[monitor]` line (events, partitions, households, rejected readings by reason, latency) and a table of completed hourly windows.

### 6.10 Benchmarks: throughput, scalability, latency

Stop every other Spark job first, so they don't compete for CPU.

**Create the benchmark topics** (16 partitions):
```bash
for t in energy-bench-b1 energy-bench-b2 energy-bench-b4 energy-bench-b8 energy-bench-live energy-perf; do ~/kafka/bin/kafka-topics.sh --create --topic $t --partitions 16 --replication-factor 1 --bootstrap-server localhost:9092; done
```

**Load January 2013 from 1, 2, 4 and 8 blocks.** This also measures the producer's throughput:
```bash
for b in 1 2 4 8; do python src/producer/replay.py --topic energy-bench-b$b --blocks $(seq -f "block_%g" 0 $((b-1))) --start 2013-01-01 --end 2013-01-29 --speedup 0 | grep -E "readings \||Done"; done
```

**Kafka's own capacity:**
```bash
~/kafka/bin/kafka-producer-perf-test.sh --topic energy-perf --num-records 1000000 --record-size 250 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all enable.idempotence=true linger.ms=20 compression.type=lz4
```
```bash
~/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic energy-perf --messages 1000000
```

**Spark throughput vs data size and CPU cores** (16 runs, ~20–30 minutes; writes `bench_throughput.csv`):
```bash
python src/benchmark/stream_bench.py matrix
```

**End-to-end latency vs batch interval and load** (8 runs, ~10–15 minutes; writes `bench_latency.csv`):
```bash
python src/benchmark/stream_bench.py latency
```

Absolute numbers depend on the machine; the reported results were measured on a laptop with 32 logical CPUs and 11 GiB of memory available to WSL.

### 6.11 Live demo and dashboard without Docker

**T2, live stream** (writes to `~/bigdata-output/live/`):
```bash
python src/streaming/features_stream.py --topic energy-live --fresh --show-top 5 --forecast-model ~/bigdata-output/models/forecast_h1_gbt
```

**Dashboard API** (new terminal, venv active):
```bash
cd dashboard/backend && uvicorn app:app --host 0.0.0.0 --port 8000
```

**Dashboard frontend** (new terminal; needs Node.js 20 or newer):
```bash
cd dashboard/frontend && npm install && npm run dev
```

Open <http://localhost:5173>, then replay data from **T3**:
```bash
python src/producer/replay.py --topic energy-live --start 2014-02-01 --end 2014-02-09 --speedup 0
```
```bash
python src/producer/replay.py --topic energy-live --start 2014-02-09 --end 2014-02-12
```

## 7. Configuration reference

**`src/producer/replay.py`**

| Option | Default | Meaning |
|---|---|---|
| `--blocks` | `block_0` | Data files to replay (e.g. `block_0 block_1`) |
| `--start`, `--end` | whole file | Date range; start inclusive, end exclusive (`YYYY-MM-DD`) |
| `--speedup` | `1800` | Simulated seconds per real second; 1800 = one half-hour per second, 0 = as fast as possible |
| `--max-sleep` | `2.0` | Longest pause, so gaps in the data don't stall the stream |
| `--topic`, `--bootstrap` | `energy-readings`, `localhost:9092` | Kafka topic and broker |
| `--dry-run` | off | Print five events instead of sending |

**`src/streaming/features_stream.py`**

| Option | Default | Meaning |
|---|---|---|
| `--topic`, `--bootstrap` | `energy-readings`, `localhost:9092` | Kafka topic and broker |
| `--trigger` | `5 seconds` | Micro-batch interval |
| `--watermark` | `1 hour` | How late a reading may arrive and still be used |
| `--window-days` | `7` | History kept per household |
| `--min-history-days` | `3` | History needed before a reading is scored |
| `--spike-threshold`, `--sustained-threshold` | `6.0`, `4.0` | Alert thresholds on the log time-of-day z-score |
| `--forecast-model` | none | Saved MLlib model to score live |
| `--output-dir`, `--predictions-dir`, `--checkpoint-dir` | `~/bigdata-output/live/...`, `~/spark-checkpoints/live` | Where results and Spark checkpoints go |
| `--fresh` | off | Delete this job's checkpoints and outputs first |
| `--show-top` | `10` | Alerts printed per batch (0 = none) |

Outputs (Option B) are written under `~/bigdata-output/`: `features/` (training data), `models/`, `results/` (all result CSVs), `predictions/`, and `live/` (live runs).

## 8. Troubleshooting

| Problem | Cause and fix |
|---|---|
| Kafka download fails from `downloads.apache.org` | Some networks block that mirror. Use `dlcdn.apache.org` (as in 6.2.1) or `archive.apache.org`. |
| First Spark run pauses for about a minute | Spark downloads its Kafka connector from Maven Central once; an internet connection is needed. |
| `Unable to load native-hadoop library`, `netlib-blas` or `SPARK_LOCAL_IP` warnings | Harmless; Spark falls back to built-in implementations. |
| `GETPID ... Coordinator load in progress` from the producer | Appears once after the broker starts; the client retries automatically. |
| PySpark warns about pandas 3 | `requirements.txt` pins pandas 2.3.3; reinstall with `pip install -r requirements.txt`. |
| Spark refuses to restart after the code or options changed | Saved checkpoints must match the query. Add `--fresh` or use a new `--checkpoint-dir`. |
| Fewer feature rows than expected after a fast replay | Start the stream before the producer, and don't combine an existing backlog with `--max-offsets-per-trigger` (see 6.4). |
| `HADOOP_CONF_DIR` is set (e.g. by a lab HDFS installation) | No action needed; every Spark job forces local files (`file:///`). |
| Docker: `kafka-init` or `spark-stream` keeps restarting | Give Docker Desktop at least 8 GB of memory (Settings → Resources) and check `docker compose logs <service>`. |
| Dashboard shows "Reading saved output" | The API is loading existing Parquet files; it updates by itself after a few seconds. |
| Ports already in use | Docker uses 8080, 29092 and 4050; the WSL set-up uses 8000, 5173 and 9092. Stop the other set-up or change the port mapping in `docker-compose.yml`. |
