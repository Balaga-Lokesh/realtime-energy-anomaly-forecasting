# CSE412 Big Data Project — Working Log

**Project Title:** Real-Time Energy Consumption Anomaly Detection and Forecasting Using Apache Kafka, Spark Streaming and Spark MLlib

**Course:** CSE412 — Big Data and Large-Scale Computing
**Team:** Solo project (1 member)
**Marks:** 20 (+ possible bonus for publication/open-source contribution)

*This document is the single source of truth for the project. It is updated after every working session and is meant to be used directly as the basis for the report, the presentation slides, and for explaining the project to the professor.*

---

## Project at a glance

**In one paragraph.** Real electricity readings from about 50 London homes (one reading every half-hour, 2011–2014) are **replayed as if they were arriving live**. A Python producer sends each reading into **Apache Kafka**, keyed by home. **Spark Structured Streaming** reads them, rejects bad readings, keeps each home's last 7 days in memory, computes features and raises **live anomaly alerts**. **Spark MLlib** models **forecast demand 30 minutes ahead** (scored live inside the stream) and group days into "kinds of day" (K-means). A **FastAPI + React dashboard** shows everything live, and the whole system starts with **one Docker Compose command**. Every part was measured: forecast accuracy, alert detection rates, throughput, scaling and latency.

**The pipeline as built:**

```
London smart-meter CSVs (real data, 2011-2014)
   |  replay.py: clean format, sort by time, replay at chosen speed
   v
Kafka topic (8 partitions, key = household id, JSON events)
   |
   v
Spark Structured Streaming  (features_stream.py)
   |  parse + validate (reject null / negative / off-schedule readings)
   |  calendar features + bank-holiday join
   |  per-household state: last 7 days of readings
   |  features: lags, rolling means, time-of-day z-scores
   |  alerts: "spike" / "sustained" (two-tier rule)
   |  MLlib GBT model: forecast each home 30 min ahead
   v
Parquet output (features, alerts, forecasts)
   |                                   Batch MLlib jobs (offline):
   v                                   forecast.py (train/evaluate models)
FastAPI (server-sent events)           cluster.py  (K-means daily shapes)
   |                                   anomaly_eval.py, stream_bench.py
   v
React dashboard (live)        Everything packaged with Docker Compose
```

**Key results:**

| Question | Answer | Where |
|---|---|---|
| How accurate are 30-min forecasts of total demand? | **6.9% error live** (Jan–Feb 2014) vs 8.7% for "repeat the last reading"; 7.2% on the Q4 2013 test set | Decisions 11, 14b |
| And for a single home? | ~30% error, barely better than "repeat the last reading": single homes are noisy, errors cancel only in the total | Decision 11 |
| Best model? | Gradient-boosted trees (GBT). "Same time last week" was the *weakest* baseline | Decision 11 |
| Does weather help? | No, under 2% gain even with perfect weather | Decision 14c |
| How good are the alerts? | Chosen rule: ~1 false alert per home every 6 days, catches 55% of "+1 kWh for 2 hours" events and 64% of +2 kWh spikes; small anomalies are undetectable | Decision 14a |
| What kinds of day exist? | Two: "evening-heavy" (out during the day) and "spread-out" (at home) | Decision 12 |
| What limits speed? | The per-home Python step in Spark (~22K readings/s), not Kafka (~259K/s); more than ~8 cores barely helps (Amdahl's law, ~30% serial) | Decision 15 |
| How fast is it end to end? | Delay ≈ half the batch interval + ~1 s; 1.9 s median at ~3,700 readings/s (the live load of ~6.7 million meters) | Decision 15 |
| Is it reproducible? | The Docker run produced exactly the same counts and alerts as the development run | Decision 18 |

**How to read this document.** Sections 1–3 give the goal, the course rules and the original architecture. Section 4 holds every decision in the order it was made:

| To learn about | Read |
|---|---|
| Early design choices (data, methods, message format, scope) | Decisions 1–6 |
| Building the pipeline: environment, producer, Kafka → Spark, per-home state and alerts | Decisions 7–10 |
| Machine learning: forecasting, clustering, live scoring | Decisions 11–13 |
| Evaluation: alert accuracy, live forecast accuracy, weather; speed and scaling | Decisions 14–15 |
| Finishing: final alert rule, dashboard, Docker | Decisions 16–18 |

Decisions 1–6 were written *before* building and record the plan; later decisions sometimes correct them, and each such place is marked "**As built**". Section 9 is a glossary of the technical terms.

---

## 1. Problem Statement

> Can a distributed real-time Big Data pipeline using Apache Kafka, Spark Streaming, and Spark MLlib effectively detect anomalous electricity consumption patterns and forecast short-term energy demand at scale?

Smart meters continuously generate large volumes of time-series consumption data. As the number of meters and readings grows, single-machine processing becomes impractical for: continuous ingestion, fast anomaly detection, feature extraction over recent windows, historical pattern analysis, short-term demand forecasting, and scaling to growing event volumes.

## 2. Course Constraints

- Must use **at least 3 tools** from the CSE412 course.
- Real data must **actually flow** between the tools (no fake/mocked integration).
- Problem must be substantial enough that a single tool would be insufficient.
- Must demonstrate the complete pipeline end-to-end.
- Must produce **meaningful analytical results**, not just prove the tools run.
- **HDFS is explicitly excluded** as a primary tool — already heavily used elsewhere in the lab coursework, so it would not demonstrate new breadth.

**Tools selected:**
1. Apache Kafka — event ingestion / stream decoupling
2. Apache Spark Streaming — real-time processing, windowing, feature engineering (implemented with **Structured Streaming**, Spark's current streaming API; see Decision 9)
3. Apache Spark MLlib — anomaly detection + demand forecasting models

## 3. Pipeline Architecture

The original design (the as-built version, with the concrete components, is in "Project at a glance"):

```
Smart-Meter Dataset (real, historical)
        |
        v
Data Preparation
        |
        v
Event Generator (replays real data as a live-timed stream)
        |
        v
+------------------+
|   Apache Kafka    |   <- event stream, partitioned by household (LCLid)
+--------+-----------+
         |
         v
+--------------------------+
|     Spark Streaming       |
|  parsing / validation     |
|  filtering                |
|  window processing        |
|  aggregation               |
|  feature engineering       |
+-------------+--------------+
              |
              v
      +---------------+
      |  Spark MLlib   |
      +---+--------+---+
          |        |
          v        v
   Anomaly     Demand
   Detection   Forecasting
          |        |
          +---+----+
              v
       Analytics Output
              v
          Dashboard
```

## 4. Key Decisions Made So Far

### Decision 1 — Real-time data source strategy
**Question raised:** Since per-household live smart-meter feeds are not publicly available (private utility infrastructure, gated by privacy law), how can the project be genuinely "real-time"?

**Decision:** "Real-time" refers to the **pipeline's processing mode**, not the physical origin of the data. This is standard practice for streaming-system coursework and demos.

- **Train offline** on real historical smart-meter data.
- **Simulate live arrival** with an event generator that replays real historical rows into Kafka with realistic (or accelerated) timing — the data is 100% real, only the arrival timing is simulated. This satisfies the course requirement that "real data actually flows between the tools."
- **Optional stretch goal:** add a secondary Kafka producer pulling genuinely live public grid-level data (e.g. EIA API, ENTSO-E Transparency Platform, or UK National Grid ESO API) alongside the simulated per-household stream, for extra credibility. Not required — add only if time permits.

### Decision 2 — Dataset selection
**Options considered:**

| Dataset | Granularity | Verdict |
|---|---|---|
| UCI Individual Household Power Consumption | 1 household, 1-min | Too small — weak multi-entity story |
| **London Smart Meters (chosen)** | ~5,500 households, half-hourly, 2011-2014 | Selected |
| PJM Hourly Energy Consumption | Grid-level, hourly | Aggregate only — weak for per-meter anomaly detection |
| UMass Smart* | Multi-home, submetered | Harder to access/messier |
| REFIT | 20 houses, 8-second | High-frequency but small household count |

**Decision:** **London Smart Meters** dataset (Kaggle: `jeanmidev/smart-meters-in-london`). Reasoning:
- Multi-household (~5,500 meters) → genuine anomaly-detection signal (deviation from own history and from peer households).
- Large enough volume to justify a distributed pipeline.
- Natural Kafka partition key: household ID (`LCLid`).
- Half-hourly granularity is light enough to prototype quickly, but can be replayed at accelerated speed to simulate real-time load.
- Includes ready-made socioeconomic segmentation (`Acorn_grouped`) usable as a feature.

**Dataset acquired:** downloaded as `archive.zip` (~1.19 GB compressed, ~10.2 GB uncompressed for all formats). Extracted only what's needed into `data/raw/`:
- `halfhourly_dataset/halfhourly_dataset/*.csv` — 112 block files, real per-household half-hourly readings (~7.5 GB). This is the primary data source for both training and the Kafka replay stream.
- `informations_households.csv` — household metadata: `LCLid`, tariff type (`stdorToU`), Acorn socioeconomic group, Acorn_grouped, source block file.
- `acorn_details.csv`, `uk_bank_holidays.csv`, `weather_daily_darksky.csv`, `weather_hourly_darksky.csv` — supporting/contextual data.

**Deliberately skipped:** `daily_dataset` and `hhblock_dataset` — both are redundant re-aggregations of the same half-hourly data (357 MB and 1.6 GB respectively). Not extracted, to avoid duplicating ~2 GB of derivable data; daily stats can be computed from the half-hourly data directly in Spark if needed.

**Verified schema (`halfhourly_dataset` block CSVs):**
```
LCLid,tstp,energy(kWh/hh)
MAC000002,2012-10-12 00:30:00.0000000, 0
```
- `LCLid` — household ID (string, e.g. `MAC000002`)
- `tstp` — timestamp with fractional seconds suffix (`.0000000`) — needs cleaning before casting to a proper timestamp type
- `energy(kWh/hh)` — energy reading, **stored with a leading space** as a string — needs trimming/casting to double before use (**As built:** padded on *both* sides, and missing readings are the string `Null`; see Decision 8)

**Household metadata schema (`informations_households.csv`):**
```
LCLid, stdorToU, Acorn, Acorn_grouped, file
```

### Decision 3 — Anomaly detection methodology
**Decision:** Two-layer approach, so both Spark Streaming and MLlib are genuinely load-bearing (not just one tool doing all the work):

1. **Streaming layer (Spark Streaming, real-time, cheap):** rolling z-score per household — compare each new half-hourly reading against that household's own rolling mean/std over a sliding window. Flags sudden spikes/drops instantly.
2. **MLlib layer (batch-refreshed periodically):** cluster households by consumption-shape features (mean, std, peak usage, time-of-day profile, `Acorn_grouped` category) using K-means or a Gaussian Mixture Model. A household whose current window falls far from its assigned cluster centroid is flagged as a behavioral/shape anomaly — catches cases where no single reading is extreme, but the overall daily pattern has shifted.

**As built:**
- The streaming layer compares each reading with the household's usual use **at the same time of day** (a time-of-day z-score on a log scale), not with its overall weekly average, because a plain z-score treats every normal evening peak as unusual (Decision 10). The final alert rule has two tiers, "spike" and "sustained", chosen by an evaluation with injected anomalies (Decisions 14a, 16).
- The MLlib layer uses **K-means only**, clustering each **household-day** by the *shape* of its daily use (share of energy per hour). Acorn group was left out because the households used are all in one group (Decision 12).

### Decision 4 — Forecasting methodology
**Decision:** Short-term forecasting (next 1–4 half-hour steps) using **Spark MLlib regression** — Gradient-Boosted Trees or Random Forest Regressor — trained on lag features, time-of-day, day-of-week, and optionally weather features (now available via `weather_hourly_darksky.csv`). Retrained periodically on recent windows.

**As built:** models were trained once, on January–September 2013, and stayed accurate on data 4–6 months newer (Decision 14b), so periodic retraining was not implemented. Weather was tested and rejected (Decision 14c). Results are in Decision 11.

**Why not a sequence model (e.g. LSTM):** MLlib has no native RNN/sequence-model support. Pulling in a separate deep-learning framework just for forecasting would dilute the "3 genuinely integrated tools" story the course requires. Tree-based regression on engineered lag features is a well-established, defensible substitute for short-horizon forecasting and stays inside the chosen toolset.

#### 4a. Framing: forecasting as supervised regression
MLlib has no time-series models (no ARIMA, exponential smoothing or RNNs), so forecasting is framed as a supervised regression problem, which MLlib does support natively:

```
features: energy(t-1), energy(t-2), ..., energy(t-48)   <- same half-hour yesterday
          energy(t-336)                                  <- same half-hour last week
          rolling mean / std (computed by Spark Streaming)
          hour_of_day, day_of_week, is_bank_holiday
          acorn_group, tariff_type, temperature (optional)
target:   energy(t+1) ... energy(t+4)
```

This strengthens tool integration: the rolling statistics Spark Streaming computes for the z-score anomaly layer are reused as forecasting features, so each stage feeds the next.

#### 4b. Why tree ensembles among MLlib regressors
- **Non-linear interactions.** Consumption depends on combinations (e.g. weekday evening × affluent group × cold day). Trees learn these automatically; linear models cannot without manual interaction terms.
- **Mixed feature types.** Categorical (Acorn, tariff) and numeric (lags, temperature) features are handled directly, with no scaling needed.
- **Robust to messy data.** Smart-meter readings are spiky, zero-heavy and skewed; trees handle this better than linear models.
- **Scale and streaming inference.** ~167M half-hourly readings. MLlib trains trees in a distributed way, and a trained model can score a streaming DataFrame via `model.transform()`, which puts MLlib directly inside the stream.

#### 4c. GBT vs Random Forest (both kept, compared at Step 11)

| | Random Forest | Gradient-Boosted Trees |
|---|---|---|
| Accuracy | Good | Usually better |
| Training | Trees trained in parallel, fast | Trees trained sequentially, slower |
| Tuning | Forgiving | Sensitive (learning rate, depth, iterations) |
| Overfitting risk | Low | Higher |

#### 4d. Alternatives considered and why they were not chosen

| Family | Examples | Strengths | Why not the primary model |
|---|---|---|---|
| Naive baselines | Persistence (next = last value), seasonal naive (same slot yesterday / last week) | Trivial, often surprisingly strong | Not a model on its own, but **included as mandatory baselines** |
| Other MLlib regressors | `LinearRegression` (Ridge/Lasso), `GeneralizedLinearRegression`, `DecisionTreeRegressor`, `FMRegressor` | Fast, interpretable | Weaker on non-linear interactions; used as comparison points |
| Classical statistical | ARIMA/SARIMA, Holt-Winters, Prophet | Designed for time series, give prediction intervals | Not in MLlib. Needs one model per household (~5,500 fits) and is hard to update in a stream. Possible via `applyInPandas` + statsmodels, but then Spark only orchestrates and MLlib does no real work |
| Boosting libraries on Spark | XGBoost (`xgboost.spark`), LightGBM (SynapseML) | Often more accurate than MLlib GBT, distributed | Extra dependency outside the chosen toolset; candidate stretch comparison |
| Deep learning | LSTM, GRU, TCN, N-BEATS, Temporal Fusion Transformer | Learn sequential structure directly; strong at scale | Requires PyTorch/TensorFlow, which breaks the "3 integrated tools" story; heavy to train and awkward to serve inside Spark Streaming |
| Time-series foundation models | Chronos, TimesFM, Moirai | Zero-shot forecasting, no training | Same toolset problem; the ML work would not be ours and would not demonstrate MLlib |

#### 4e. Known limitations (to be stated in the report)
- **No extrapolation.** Trees cannot predict outside the target range seen in training, so record demand peaks will be underestimated.
- **Temporal structure only via features.** The model has no built-in notion of sequence; quality depends on lag-feature engineering.
- **Multi-step strategy.** Use the **direct** strategy (one model per horizon, t+1 … t+4) rather than the recursive one (feeding predictions back as inputs), which accumulates error.
- **No native prediction intervals.** MLlib GBT has no quantile loss; approximate uncertainty can be derived from the spread of RF's individual tree predictions.

#### 4f. Evaluation plan (Step 11)
Models compared on the same train/test split (split by time, never shuffled):
1. Seasonal naive (same half-hour last week): **the baseline to beat**
2. `LinearRegression` on the same features
3. `RandomForestRegressor`
4. `GBTRegressor`
5. *(optional)* SARIMA on total demand across all households, as an outside reference

Metrics: MAE, RMSE, and MAPE. MAPE is unreliable because of the many zero readings, so a zero-safe alternative (sMAPE or WAPE) will also be reported. If GBT does not clearly beat seasonal naive, that is reported honestly as a finding.

**As built:** "same half-hour last week" turned out to be the *weakest* baseline; "repeat the last reading" (persistence) was the one to beat (Decision 11). Two more baselines were added (persistence, same time yesterday); MAPE was dropped in favour of WAPE, sMAPE and an aggregate (total-demand) WAPE; the optional SARIMA reference was not done.

### Decision 5 — Kafka event schema design

**Topic:** `energy-readings`, partitioned by `household_id` (i.e. `LCLid`) — guarantees all readings for one household land on the same partition, which is required for correct per-household stateful aggregation (rolling z-score) in Spark Streaming without cross-partition shuffling.

**Event schema (JSON):**
```json
{
  "household_id": "MAC000002",
  "timestamp": "2012-10-12T00:30:00Z",
  "energy_kwh": 0.123,
  "acorn_group": "Affluent",
  "tariff_type": "Std",
  "event_time": "2026-09-14T18:42:01.123Z",
  "source_block": "block_0"
}
```

- `household_id`, `timestamp`, `energy_kwh` — core reading, sourced from the half-hourly CSVs (cleaned: trimmed energy value, timestamp with fractional-seconds suffix parsed properly).
- `acorn_group`, `tariff_type` — enriched at the **producer**, not via a Spark Streaming join, by joining against `informations_households.csv` once at event-generation time. A stream-side join against slowly-changing reference data is a legitimate advanced Spark Streaming pattern, but adds real complexity (broadcast joins, state management) for metadata that never changes per household — not worth it for this project's scope. Flagged as a deliberate simplification, and a candidate stretch feature if we want to demonstrate streaming joins later.
- `event_time` — separate from `timestamp`, generated by the producer at send time. This distinguishes *when the reading happened* from *when the system observed it* — the reason Spark Streaming has watermarking/event-time semantics at all. Keeping both fields, even on a simulated feed, lets the report and demo talk about event-time windowing rather than only processing-time windowing.
- `source_block` — lineage/debugging field, not used by any model.

**Format:** JSON, not Avro/Protobuf. Explicit tradeoff: JSON is larger on the wire and slower to (de)serialize, but keeps producer/consumer code simple and human-readable while debugging, and our schema is fixed (no independent evolution across teams/services to protect against) — the exact problem Avro + Schema Registry solves doesn't exist here.

**What real industry-grade Kafka design adds that we are deliberately NOT building, and why:**

| Practice | Purpose | Why skipped here |
|---|---|---|
| Schema Registry (Avro/Protobuf) | Central versioned-schema enforcement across independent producers/consumers | Fixed schema, single producer we fully control — nothing to protect against |
| Schema evolution policy | Add/remove fields without breaking live consumers | Schema never changes after design time |
| Binary serialization | Smaller/faster messages | Irrelevant at our event volume (thousands/sec at most) |
| Dead-letter topic | Isolates malformed events instead of dropping/crashing | Our producer is one script we control — malformed events shouldn't occur; documented gap, not silently missed |
| PII/security (encryption, ACLs, TLS) | Protects real personal data | Household IDs are already anonymized, single-user local environment |

**What we ARE adding, because it's cheap and genuinely correct** (built in Step 7): idempotent producer (`enable.idempotence=true`) to prevent duplicate events on retry, and explicit topic configuration (partition count, retention) rather than relying on broker defaults.

**As built:** the schema was used unchanged. Topics: `energy-readings` during development (Steps 7–10), `energy-live` for live runs and the Docker demo (Decisions 16, 18), and `energy-bench-*` for benchmarks (Decision 15). The "streaming join" mentioned above was demonstrated after all, with the bank-holiday calendar (a stream-static broadcast join, Decision 10).

### Decision 6 — Scope calibration ("production-grade" vs. production)
Given this is a solo, deadline-bound course project, the target is **production-shaped, not full production**:

- **In scope:** proper schema design, error handling in the streaming job, checkpointing, clean repo/module structure, tests for feature-engineering logic.
- **Out of scope:** multi-broker Kafka clusters, Kubernetes, auth/security hardening, full monitoring stacks.

Any place a real production system would do more, this will be explicitly flagged as a simplification, so the scope tradeoff is always visible and explainable to the professor.

### Decision 7 — Development environment
The whole pipeline runs in **WSL 2 (Ubuntu 26.04)**, not native Windows. Spark on Windows needs `winutils.exe`/`HADOOP_HOME` patches and is unreliable for streaming checkpoints; WSL gives a real Linux environment.

| Component | Version | Location / notes |
|---|---|---|
| Java | OpenJDK 17 | `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64` |
| Python | 3.14 | virtual env at `~/venvs/bigdata` |
| Apache Spark | 4.2.0 | via the `pyspark` pip package (bundles Spark; local mode) |
| Apache Kafka | 4.3.1 (Scala 2.13) | `~/kafka`, **KRaft mode** (no ZooKeeper), data in `~/kafka-data` |
| Kafka client | confluent-kafka 2.15.1 | Python binding of librdkafka |
| pandas / pyarrow | 2.3.3 / 25.0.1 | pandas pinned < 3.0: PySpark 4.2 warns it does not fully support pandas 3 |

- **One copy of the code, visible from both OSes:** the project lives on `E:\Academic Projects\Big-data_Project`, which WSL sees as `/mnt/e/Academic Projects/Big-data_Project`, with a symlink `~/bigdata-project` for convenience.
- **Kafka topic** `energy-readings`: 8 partitions (one Spark task per partition, so up to 8-way read parallelism), replication factor 1 (single broker; a real cluster would use 3), `retention.ms` explicitly set to 7 days.
- **Gotcha:** `~/.bashrc` sets `HADOOP_CONF_DIR` for the lab's HDFS setup, so Spark may resolve bare paths against HDFS. All Spark paths in this project use explicit `file:///` URIs.
- Apache's main mirror (`downloads.apache.org`) was unreachable from the network; Kafka was downloaded from the CDN mirror `dlcdn.apache.org`.

### Decision 8 — Producer responsibilities: normalise format, don't filter quality
Findings from inspecting the raw block files:
- Rows are ordered **by household, then time**, not by time across households. A live feed must be time-ordered, so the producer re-sorts all loaded readings by timestamp before replay.
- The energy value is space-padded on **both** sides (`" 0.53 "`), not just leading.
- Missing readings are stored as the literal string `Null` (50 in `block_0`), and some readings fall off the half-hour grid (e.g. `12:37:27`).
- ~37K readings in `block_0` belong to households with unknown Acorn group (`ACORN-`).

**Decision:** the producer only **normalises format** (parses timestamps, trims/casts energy, enriches with household metadata). It does **not** drop bad readings: `Null` energy is sent as JSON `null`, and off-grid timestamps are sent as-is. Data-quality validation and filtering happen in **Spark Streaming** (the "parsing / validation / filtering" stage of the architecture), which keeps that stage genuinely load-bearing and mirrors reality, where a live feed would contain these faults.

**Replay timing:** readings are grouped by timestamp; between consecutive timestamps the producer pauses for `gap / speedup` seconds (capped by `--max-sleep` so multi-day gaps in the data don't stall the stream). Default `--speedup 1800` = one half-hour tick per real second (one simulated day ≈ 48 s). `--speedup 0` sends as fast as possible, for throughput testing in Step 12.

**Known limitation:** the producer loads and sorts the selected blocks in memory with pandas. That is fine for a handful of blocks (~1.2M rows each) but not for all 112 blocks (~167M rows). Full-scale replay would need a Spark data-preparation job that writes time-sorted Parquet first.

**Step 7 verification (2026-09-28, `block_0`):**

| Test | Command | Result |
|---|---|---|
| Schema check | `replay.py --dry-run` | 1,222,670 readings, 50 households, 2011-12-03 → 2014-02-28; 50 null readings kept; events match the Decision 5 schema |
| Bulk delivery | `replay.py --start 2013-01-01 --end 2013-01-02 --speedup 0` | 2,304 sent / 2,304 delivered / 0 failed |
| Paced replay | `replay.py --start 2013-01-02 --end 2013-01-03` (speedup 1800) | 48 events/s (48 households × 1 tick/s); one simulated day in 47.1 s; 0 failed |
| Read-back | `kafka-console-consumer.sh --from-beginning` | 4,608 messages read = 2 days × 2,304 |
| Partitioning by key | distinct (partition, household) pairs | 48 pairs for 48 households, so each household is on exactly one partition, as required for per-household stateful processing in Spark |

A one-time `GETPID ... Coordinator load in progress` warning appears on the first idempotent producer after a broker start; the client retries automatically and it has no effect on delivery.

### Decision 9 — Kafka → Spark Structured Streaming integration (Step 8)
Job: [src/streaming/ingest_stream.py](src/streaming/ingest_stream.py). Uses **Structured Streaming** (DataFrame API with micro-batches), not the legacy DStream API, which is deprecated in Spark 4.

- **Source:** Kafka connector `spark-sql-kafka-0-10_2.13` (fetched automatically via `spark.jars.packages`). One Spark task per Kafka partition, so 8-way parallel reads.
- **Parsing:** `from_json` with an explicit schema; timestamps parsed with `try_to_timestamp`. Spark 4 runs in ANSI mode by default, where a single bad cast fails the whole query; the `try_*` functions turn bad values into `null` so they can be rejected instead.
- **Validation:** each event gets a `reject_reason`, checked in priority order: `malformed` (unparseable JSON/timestamp) → `null_energy` → `negative_energy` → `off_grid_timestamp` (not on the half-hour). Only rows with no reason continue downstream.
- **Two concurrent streaming queries on the same source:**
  1. `validation_monitor` (`foreachBatch`): per micro-batch prints event count, partitions and households seen, valid vs rejected by reason, reading-time range, and end-to-end latency (producer `event_time` → Spark batch time).
  2. `demand_windows`: **event-time** tumbling 1-hour windows over valid readings (total, average and max kWh), with a 1-hour **watermark**, in **append** mode, so each window is emitted exactly once, when it is final.
- **Fault tolerance:** each query checkpoints Kafka offsets and aggregation state to `~/spark-checkpoints/ingest_stream/` (WSL-native disk, not `/mnt/e`), so a restarted job resumes exactly where it stopped. `--fresh` deletes checkpoints to start over (needed whenever the aggregation logic changes, because saved state must match the query).
- **Config:** `spark.sql.shuffle.partitions=8` (default 200 is wasteful for local mode), session time zone UTC, `fs.defaultFS=file:///` (see Decision 7 gotcha).
- **Known simplification:** Spark does not support exact distinct counts in streaming aggregations, so households per window uses `approx_count_distinct` with 1% relative error (exact at this scale). At the default 5% it reported 49 instead of 48 in the first test.

**Step 8 verification (2026-09-28):**

| Test | Result |
|---|---|
| Backlog of 4,608 events (1–2 Jan 2013) | Hourly windows 1 Jan 00:00 → 2 Jan 21:00 emitted, each with 96 readings (48 households × 2 half-hours) |
| Watermark-driven window emission | 2 Jan 22:00 and 23:00 windows were held back and emitted only once 3 Jan data advanced the watermark |
| Live paced replay (3 Jan, 48 events/s) | 240 events per 5 s batch, from all 8 partitions, 0 rejected; 2–3 windows closed per batch |
| Validation (18–19 Dec 2012) | 4,850 events: 4,800 valid, **50 rejected as `null_energy`** (the 50 real `Null` readings in `block_0`). These rows also have off-grid timestamps but are counted once, under the higher-priority reason |
| Late data | The 18–19 Dec valid readings were ~2 weeks behind the watermark, so the demand query **dropped them** (empty output batch), while the monitor still counted them. This demonstrates watermark semantics |
| Reprocessing from scratch (`--fresh`) | All 11,762 events arrive in one batch, so nothing is behind the watermark yet: the 18–19 Dec windows **are** included this time (100 readings / 50 households per hour), next to the Jan windows (96 / 48). Watermark drops depend on **arrival order**, not on the data itself, so a replay can produce different window output than the original live run. Households now exact (48 / 50) with `rsd=0.01` |
| End-to-end latency | avg ≈ 2.35 s, max ≈ 4.35 s with a 5 s trigger, i.e. ≈ trigger/2 on average and ≈ one trigger at worst. Latency is dominated by the micro-batch interval, not processing time (a Step 12 finding to quantify across trigger sizes) |

### Decision 10 — Stateful streaming feature engineering (Step 9)
Files: [src/streaming/features.py](src/streaming/features.py) (pure feature logic, unit-tested in [tests/test_features.py](tests/test_features.py)), [src/streaming/features_stream.py](src/streaming/features_stream.py) (Spark job), [src/analysis/feature_summary.py](src/analysis/feature_summary.py) (batch summary of the output).

**Stateful processing.** Each household's last **7 days (336 readings)** is kept in Spark's streaming state via `applyInPandasWithState`, keyed by `household_id`. This is why Kafka is partitioned by household. State is checkpointed with the Kafka offsets, so features survive restarts. Households silent for 7 days of event time are evicted (event-time timeout, driven by a 1-hour watermark). Readings older than or equal to a household's latest reading are dropped as duplicates/out-of-order.

**Features per reading:**

| Group | Features | Used for |
|---|---|---|
| Time / calendar | half-hour `slot` (0–47), `hour`, `day_of_week`, `is_weekend`, `is_holiday` (stream-static broadcast join with `uk_bank_holidays.csv`) | forecasting |
| Lags | `lag_1` (30 min), `lag_2` (1 h), `lag_48` (same slot yesterday), `lag_336` (same slot last week), exact timestamp lookups, `null` when missing | forecasting |
| Rolling | `mean_2h`, `mean_24h`, 7-day `roll_mean`, `roll_std` | forecasting, anomaly |
| Plain z-score | `z_rolling = (x − 7-day mean) / 7-day std` | comparison baseline |
| Time-of-day z-score | `slot_mean` = this household's mean at this half-hour over 7 days; `resid_std` = spread of its readings around their own slot means; `z_seasonal = (x − slot_mean) / resid_std` | anomaly flag |

Safeguards: a reading is scored only after 3 days of history (so each half-hour slot has ≥ 2 past values); a 0.05 kWh floor on the spread stops near-constant households from producing huge z-scores; flag = `|z_seasonal| > threshold`. (**As built:** this first rule, at threshold 3, raised far too many alerts; it was replaced by the two-tier log-scale rule in Decision 16.)

**Why a time-of-day z-score.** A plain rolling z-score compares every reading with the household's overall weekly average, so a normal evening peak looks unusual. In the unit test, a normal 19:00 peak scores `z_rolling = 2.53` but `z_seasonal = 1.0`.

**Output:** every feature row is appended to Parquet at `~/bigdata-output/features` (the training set for Step 10); each micro-batch prints a summary and its top anomalies. Writing through `foreachBatch` is **at-least-once**: a batch replayed after a crash can be written twice (documented simplification; an idempotent sink would key files by batch id).

**Implementation issues hit:**
- PySpark 4.2's Python worker cannot parse `ARRAY` columns in the state schema (`KeyError: 'elementType'` inside PySpark's own schema parser). Workaround: state stored as two `BINARY` fields holding numpy arrays (`tobytes` / `frombuffer`), which is also more compact.
- Python UDF workers must be able to import `features.py`; `PYTHONPATH` is set before the Spark JVM starts so workers inherit it.
- Dataset quirk: ~36.5K readings in `block_0` carry float-export noise (e.g. `1.4170001`, `1.6059999`). Values are passed through unchanged; the effect is negligible.

**Step 9 results (2026-09-28): 18–19 Dec 2012 + 1–14 Jan 2013, `block_0`:**
37,007 feature rows, 50 households, **25,295 scored** (from 4 Jan, once 3 days of history existed), 16,079 with a `lag_336` value (from 8 Jan). Kafka → Spark → state → Parquet ran without errors during a paced replay at 480 events/s.

| Threshold | Time-of-day z flags | % of scored | Flags per household per day | Plain rolling z flags | % of scored |
|---|---|---|---|---|---|
| 3 | 867 | 3.43 | 1.64 | 589 | 2.33 |
| 4 | 416 | 1.64 | 0.79 | 258 | 1.02 |
| 5 | 213 | 0.84 | 0.40 | 126 | 0.50 |
| 6 | 124 | 0.49 | 0.23 | 64 | 0.25 |

**Findings:**
1. **Threshold 3 is far too sensitive for alerts.** A normal distribution would flag ~0.3% at |z| > 3; real consumption flags 3.4% (1.6 alerts per household per day). Household consumption is heavy-tailed: kettles, showers and ovens create legitimate short spikes.
2. **Flags are 92% spikes, 8% drops** (796 vs 71). Consumption is bounded below by zero and skewed right, so drops rarely reach extreme z-values.
3. **The two z-scores flag different things; neither is simply better.** The plain z-score's flags concentrate at the evening peak (37% of its flags fall in 18:00–21:59 vs 28% for time-of-day z), confirming the peak bias. But the time-of-day z flags *more* readings overall, mostly daytime (09:00–17:00) spikes. Removing the daily pattern leaves a smaller spread, so daytime appliance use, unusual for that hour, stands out. My earlier expectation that time-of-day z would simply produce fewer false alarms was **not** confirmed.
4. **Flag rates vary a lot by household** (up to 7.4% of readings for MAC003740, avg 0.19 kWh), so a single global threshold fits households unevenly.
5. **No ground-truth labels exist**, so these numbers measure alert volume, not accuracy. Accuracy needs the Step 11 evaluation with injected synthetic anomalies (known timing and size) to measure detection rate vs false-alert rate for each method and threshold.

**Full-year confirmation (after the Step 10 backfill: 816,467 scored readings, 2013):** the pattern holds at scale. |z| > 3 flags 3.07% (time-of-day z, 1.41 per household per day) vs 2.25% (plain z); 91% of time-of-day flags are spikes; 40.7% of plain-z flags fall in 18:00–21:59 vs 31.4% of time-of-day flags. At 20:00–21:59 the plain z-score flags *more* than the time-of-day z-score, the clearest sign of its evening-peak bias.

### Decision 11 — Forecasting with Spark MLlib (Step 10a/10b)
Script: [src/ml/forecast.py](src/ml/forecast.py). Shared model-input definitions: [src/streaming/forecast_features.py](src/streaming/forecast_features.py), used by both training and live scoring so features are built identically (avoids training/serving skew).

**Training data by backfill.** Rather than computing features separately for training, the rest of 2013 (15 Jan → 31 Dec) was replayed at full speed through the same Kafka → Spark Streaming pipeline, so the training table is produced by exactly the code that scores live data. The stream was started before the producer so each micro-batch covered the same time range on all partitions (with a pre-existing backlog plus `maxOffsetsPerTrigger`, uneven partitions could drift apart by more than the 1-hour watermark and rows would be silently dropped). **Check: 828,323 feature rows = 37,007 earlier + 791,316 valid readings in the raw file for that range, so zero loss and zero duplicates.**

**Setup:**
- Direct multi-step strategy: one model per horizon h = 1–4 half-hours (30–120 min). Label = the same household's reading at t + h; rows whose t + h reading is missing (gaps) are skipped.
- Inputs: only what the stream emits for the reading at t (`energy_kwh`, lags 1/2/48/336, 2 h and 24 h means, 7-day mean/std, Acorn, tariff) plus the calendar of the target time (half-hour slot, day of week, weekend, bank holiday).
- Time-based split: train on targets before 2013-10-01 (Jan–Sep, ~608K rows per horizon), test on Oct–Dec 2013 (~197K rows). No shuffling.
- Models: `LinearRegression` (one-hot categoricals, small L2), `RandomForestRegressor` (60 trees, depth 10), `GBTRegressor` (60 iterations, depth 6). Fixed, untuned hyperparameters (no validation-set search: a documented simplification). Negative predictions clipped to 0.
- Baselines: persistence (next = current), seasonal naive day (same slot yesterday), seasonal naive week (same slot last week).
- Metrics: MAE, RMSE (kWh per half-hour), WAPE (Σ|error| / Σactual, safe with zeros), sMAPE, and **aggregate WAPE**: WAPE of total demand across all households per half-hour. MAPE was dropped because many readings are 0.

**Test-set results (Oct–Dec 2013, `block_0`):**

| Horizon | Model | MAE | RMSE | WAPE | sMAPE | Aggregate WAPE | Train (s) |
|---|---|---|---|---|---|---|---|
| 30 min | persistence | 0.1424 | 0.2736 | 0.3110 | **0.3221** | 0.0870 | – |
| | seasonal naive day | 0.2271 | 0.4266 | 0.4960 | 0.4580 | 0.1152 | – |
| | seasonal naive week | 0.2422 | 0.4439 | 0.5289 | 0.4984 | 0.1178 | – |
| | linear regression | 0.1430 | **0.2502** | 0.3124 | 0.3713 | **0.0717** | 6 |
| | random forest | **0.1412** | 0.2644 | **0.3084** | 0.3328 | 0.0870 | 25 |
| | GBT | 0.1426 | 0.2630 | 0.3115 | 0.3366 | 0.0718 | 41 |
| 60 min | persistence | 0.1876 | 0.3473 | 0.4098 | **0.3968** | 0.1361 | – |
| | seasonal naive day | 0.2272 | 0.4267 | 0.4961 | 0.4581 | 0.1152 | – |
| | linear regression | 0.1807 | **0.2995** | 0.3946 | 0.4634 | 0.0937 | 4 |
| | random forest | **0.1745** | 0.3052 | **0.3810** | 0.4103 | 0.1105 | 24 |
| | GBT | 0.1748 | 0.3031 | 0.3817 | 0.4160 | **0.0883** | 38 |
| 90 min | persistence | 0.2178 | 0.3896 | 0.4755 | 0.4595 | 0.1814 | – |
| | seasonal naive day | 0.2272 | 0.4267 | 0.4961 | 0.4581 | 0.1153 | – |
| | linear regression | 0.1993 | 0.3221 | 0.4353 | 0.5123 | 0.1071 | 4 |
| | random forest | 0.1912 | 0.3245 | 0.4175 | 0.4502 | 0.1228 | 23 |
| | GBT | **0.1890** | **0.3208** | **0.4127** | **0.4492** | **0.0974** | 38 |
| 120 min | persistence | 0.2417 | 0.4216 | 0.5276 | 0.5038 | 0.2259 | – |
| | seasonal naive day | 0.2272 | 0.4267 | 0.4962 | 0.4582 | 0.1152 | – |
| | linear regression | 0.2104 | 0.3355 | 0.4595 | 0.5405 | 0.1160 | 4 |
| | random forest | 0.2005 | 0.3350 | 0.4377 | **0.4725** | 0.1282 | 23 |
| | GBT | **0.1982** | **0.3312** | **0.4327** | 0.4736 | **0.1029** | 38 |

(Seasonal naive week omitted for 60–120 min: identical to 30 min, and always the worst baseline.)

**Top features, 30 min ahead:** GBT: current reading 0.68, target slot 0.07, 24 h mean 0.05, 7-day std 0.04. RF spreads importance over correlated recent-usage features (current reading 0.40, `lag_1` 0.18, 2 h mean 0.17), an expected effect of its random feature subsets.

**Findings:**
1. **At 30 minutes, models barely beat persistence per household** (WAPE 30.8% vs 31.1%). Consumption is strongly autocorrelated over half an hour, so the current reading already carries most of the signal. Models mainly cut large errors (RMSE −8.5% for LR).
2. **The models' advantage grows with horizon:** at 120 min GBT beats the best baseline by 12.8% per household (WAPE 43.3% vs 49.6%) and 10.7% on aggregate demand.
3. **Household-level demand is noisy; aggregate demand is predictable.** Best per-household WAPE is 31–43%, but aggregate WAPE is 7–10%, because individual errors cancel when households are summed. The practical value of forecasting is at feeder/grid level.
4. **Correction to Decision 4:** "same time last week" was expected to be the baseline to beat, but it was the **weakest** baseline at every horizon. **Persistence** is the strongest up to 90 min; "same time yesterday" becomes stronger at 120 min.
5. **GBT is the best overall model:** best or joint-best aggregate WAPE at every horizon and best per-household error from 90 min on. LR has the best RMSE at short horizons but the worst sMAPE (it predicts middling values when true usage is near zero). RF is worse than seasonal naive on aggregate demand at 90–120 min, suggesting a systematic bias that cancels less well when summed.
6. **Cheap to train at this scale:** under 45 s per model on ~608K rows, local mode.

**Limitations:** one block of 49 households, all Affluent (plus one unknown), so the Acorn feature carries almost no information and results may not generalise to other socio-economic groups; one test period (Q4, including Christmas); untuned hyperparameters. Weather features were tested later and did not help (Decision 14c).

### Decision 12 — Shape clustering with K-means (Step 10c)
Script: [src/ml/cluster.py](src/ml/cluster.py). This is the second anomaly layer from Decision 3: it catches days whose overall *pattern* is unusual even when no single reading is extreme.

**Method:**
- Each complete household-day (48 readings, non-zero total) becomes a 24-value **shape**: the share of that day's energy used in each hour, summing to 1. Normalising removes volume, so a light and a heavy user with the same routine have the same shape; volume anomalies are left to the z-score layer.
- K-means (`k` = 2–8 tried) trained on Jan–Sep 2013 household-days; `k` chosen by **silhouette**, which selected **k = 2** (full table in `results/cluster_k_selection.csv`).
- **Shape anomaly:** Euclidean distance to the assigned centre (computed in Spark SQL with `zip_with`/`aggregate`) above the 99th percentile of training distances (0.2381).
- **Habit shift:** a day falling outside the household's most common training cluster.

**Clusters (training days):**

| Cluster | Days | Weekend share | Avg kWh/day | Peak hour | Night 00–06 | Morning 06–12 | Afternoon 12–18 | Evening 18–24 | Reading |
|---|---|---|---|---|---|---|---|---|---|
| 0 | 4,716 | 23.1% | 17.0 | 20:00 | 14.3% | 21.4% | 19.7% | **44.6%** | "out during the day": energy concentrated in the evening, over-represented on weekdays |
| 1 | 8,368 | 31.4% | 21.4 | 18:00 | 16.4% | 26.3% | 28.8% | 28.5% | "at home during the day": energy spread across the day, more weekend days, ~26% more energy |

(Weekend share if days were random: 2/7 = 28.6%.)

**Test period (Oct–Dec 2013, 4,087 household-days, 46 households):**
- **Shape anomalies: 41 days (1.00%)**, exactly the rate expected from the 99% training threshold, so Q4 shapes are distributed like training shapes (no overall drift).
- **Habit shifts: 34.6% of days**, too frequent to be an anomaly signal. With only two clusters, households legitimately alternate between them (working days vs days at home). **Decision: habit shift is dropped as an alert and kept only as a descriptive measure**; distance to centre is the shape-anomaly signal.
- **Seasonality:** shape anomalies peak in summer (1.68% Jun, 1.64% Aug vs 0.4% Jan) and habit shifts are lowest in May–Jun (~24–25%) and highest in Nov–Dec (~37%). Daily shapes change with daylight and holidays, which argues for seasonal retraining (the periodic refresh in Decision 3).
- **Limitation found in the top anomalies:** 4 of the 10 most unusual test days belong to **one household (MAC003826), all Sundays** (13 Oct, 3 Nov, 10 Nov, 1 Dec), and the top day (MAC003817, 6 Oct) is also a Sunday. A household's *regular* weekly routine is flagged because clusters are global and not day-of-week aware. Remedies: per-household baselines, or separate weekday/weekend clustering. Christmas Eve (MAC003281, 24 Dec) is among the top anomalies, a plausible genuinely unusual day.

### Decision 13 — Live MLlib scoring inside the stream (Step 10d)
The streaming job ([src/streaming/features_stream.py](src/streaming/features_stream.py), `--forecast-model`) loads a saved MLlib `PipelineModel` once and applies it to every micro-batch inside `foreachBatch`. It forecasts each household's next half-hour, writes predictions to `~/bigdata-output/predictions`, and compares the total forecast with the total actual when those readings arrive in a later batch. Model inputs come from the shared [src/streaming/forecast_features.py](src/streaming/forecast_features.py), so live features are built exactly as in training. Shape clustering is **not** run per reading: it needs a complete day, so it stays a daily batch job.

**Live test (2014-01-01, paced replay, GBT 30-min model; a day never seen in training, and a bank holiday):** forecasts ran every batch for 44 households with no errors. Last batch shown:

| Time | Forecast total | Actual total | Error |
|---|---|---|---|
| 22:30 | 24.93 kWh | 27.46 kWh | −9.2% |
| 23:00 | 21.48 kWh | 21.09 kWh | +1.8% |
| 23:30 | 18.30 kWh | 17.86 kWh | +2.4% |

Live accuracy over the whole of January–February 2014 is in Decision 14b.

### Decision 14 — Evaluating analytical performance (Step 11)

#### 11a. Anomaly detection with injected synthetic anomalies
Script: [src/analysis/anomaly_eval.py](src/analysis/anomaly_eval.py). The dataset has no labelled anomalies, so accuracy was measured by injecting anomalies of known timing and size into the real Oct–Dec 2013 readings (4,087 household-days) and re-running the **same `compute_features` code the stream uses** (distributed per household with Spark `applyInPandas`).
- **600 injected events**, 100 per configuration, each on a distinct household-day at a random time: one-off **spikes** of +0.5 / +1 / +2 kWh in one half-hour, and **sustained** increases of +0.3 / +0.6 / +1 kWh per half-hour for 2 hours (+0.5 kWh per half-hour ≈ a 1 kW heater left on).
- An event counts as detected if any of its half-hours is flagged. False alerts are counted on all non-injected readings; since real data may contain genuine anomalies, this is an **upper bound** on the false-alert rate.
- Rules: plain rolling z, time-of-day z, time-of-day z on `log(1 + kWh)`, and "2 in a row" versions (this and the previous half-hour both flagged), each at |z| > 3, 4, 5, 6.

**Selected results** (full table in `results/anomaly_eval.csv`):

| Rule | False alerts / household-day | Spike +0.5 | Spike +1 | Spike +2 | Sustained +0.3 | Sustained +0.6 | Sustained +1 |
|---|---|---|---|---|---|---|---|
| time-of-day z > 3 (initial live rule) | **1.334** | 0.32 | 0.74 | 0.97 | 0.32 | 0.45 | 0.88 |
| plain rolling z > 5 | 0.155 | 0.06 | 0.24 | 0.77 | 0.07 | 0.12 | 0.29 |
| time-of-day z > 6 | 0.141 | 0.04 | 0.30 | 0.79 | 0.05 | 0.10 | 0.34 |
| log time-of-day z > 5 | 0.177 | 0.09 | **0.35** | 0.71 | 0.09 | 0.12 | 0.40 |
| log time-of-day z > 6 | 0.066 | 0.03 | 0.23 | 0.64 | 0.01 | 0.05 | 0.31 |
| time-of-day z, 2 in a row, > 4 | 0.174 | 0.01 | 0.02 | 0.02 | 0.09 | **0.20** | **0.56** |
| log time-of-day z, 2 in a row, > 4 | 0.131 | 0.01 | 0.01 | 0.01 | 0.10 | 0.17 | 0.55 |
| **combined: log 2 in a row > 4, or single > 6** | **0.169** | 0.04 | 0.24 | 0.64 | **0.11** | **0.18** | **0.55** |

**Findings:**
1. **The initial live rule (|z| > 3) is unusable:** 1.33 false alerts per household per day. Any usable rule has to run at |z| ≈ 5–6, or require persistence.
2. **Small anomalies are essentially undetectable** at a usable alert rate: +0.5 kWh spikes and +0.3 kWh sustained increases are detected < 10% of the time at ≤ 0.2 false alerts per household-day. They sit inside normal household variation. Large anomalies are caught well: +2 kWh spikes 64–79%.
3. **At a matched alert budget, time-of-day and log scaling help modestly.** Within 0.2 false alerts per household-day, the best single-reading rule is log time-of-day z > 5 (mean detection 0.293), vs 0.270 for time-of-day z > 6 and 0.258 for plain rolling z > 5, about +14% relative over the plain z-score. Log scaling mainly helps mid-size spikes (+1 kWh: 35% vs 24%).
4. **The persistence rule is the right tool for sustained anomalies:** at a similar alert budget (~0.17), "2 in a row > 4" detects **56%** of +1 kWh / 2 h events vs 40% for the best single-reading rule, but by construction it misses one-off spikes (≤ 2%).
5. **Recommended rule: two tiers on the log time-of-day z-score.** A *sustained* alert when two consecutive half-hours exceed 4, plus a *spike* alert for a single half-hour above 6. Measured: **0.169 false alerts per household-day** (the tiers overlap, so fewer than the 0.131 + 0.066 sum; about one alert per household every 6 days) and **mean detection 0.293**, tied with the best single-reading rule (log z > 5) at slightly fewer alerts. The two rules trade off: the combined rule catches more **sustained** anomalies (+1 kWh for 2 h: 55% vs 40%; +0.6: 18% vs 12%) but fewer mid-size **spikes** (+1 kWh: 24% vs 35%). The combined rule is chosen because sustained increases (heating left on, faulty appliances) are the operationally meaningful, energy-wasting anomalies, while one-off half-hour spikes are usually normal appliance use (kettle, oven, shower).

#### 11b. Live forecast accuracy on unseen data
Script: [src/analysis/live_forecast_eval.py](src/analysis/live_forecast_eval.py). The rest of `block_0` (1 Jan → 28 Feb 2014) was streamed through the pipeline with the GBT 30-minute model scoring live; the forecasts saved by the stream were then matched with the actual readings that arrived later. The model was trained on Jan–Sep 2013, so this is **4–6 months after its training data** and in a different year.

| Model (same 119,133 forecasts, 44 households) | MAE | RMSE | WAPE | sMAPE | Aggregate WAPE |
|---|---|---|---|---|---|
| Live GBT | 0.1458 | **0.2673** | 0.3013 | 0.3299 | **0.0689** |
| Persistence | **0.1435** | 0.2751 | **0.2966** | **0.3226** | 0.0872 |
| Seasonal naive day | 0.2260 | 0.4225 | 0.4670 | 0.4489 | 0.1128 |

**Findings:**
1. **Live accuracy matches offline accuracy:** aggregate WAPE 6.9% live vs 7.2% on the Q4 2013 test set, with no degradation months after training. This also confirms training and live scoring build features identically.
2. **Total-demand forecasts beat persistence by 21%** (6.9% vs 8.7% WAPE), and did so on **54 of the 58 days** from 1 Jan to 27 Feb. The 4 exceptions are 1 Jan (bank holiday), 1–2 Feb (a weekend) and 15 Feb (a Saturday); other weekends were forecast better than persistence, so the weakness is not systematic.
3. **Per household, GBT is slightly worse than persistence on MAE/WAPE** (30.1% vs 29.7%) but better on RMSE, the same pattern as offline (Decision 11): the model trades small typical errors for fewer large ones, and its value shows at the aggregate level.

#### 11c. Do weather features help?
`forecast.py --weather --models gbt` adds temperature, apparent temperature and humidity at the target hour. Observed weather stands in for a weather forecast, which is the **best case** for weather. Same Q4 2013 test rows as Decision 11 (the only 2 missing weather hours fall in the training period).

| Horizon | WAPE without → with weather | Aggregate WAPE without → with weather |
|---|---|---|
| 30 min | 0.3115 → 0.3130 | 0.0718 → 0.0719 |
| 60 min | 0.3817 → 0.3835 | 0.0883 → 0.0882 |
| 90 min | 0.4127 → 0.4159 | 0.0974 → 0.0958 (−1.6%) |
| 120 min | 0.4327 → 0.4360 | 0.1029 → 0.1006 (−2.2%) |

**Finding:** even with perfect weather, per-household error gets slightly *worse* at every horizon, and aggregate error improves by only ~2% at 90–120 min; no weather feature appears in GBT's top-6 importances. A likely explanation is that most UK homes heat with gas, so half-hourly electricity use depends only weakly on temperature, and at ≤ 2 h horizons recent usage already reflects current conditions. **Decision: weather is not used in the main model**; it may matter for day-ahead horizons, which are out of scope.

### Decision 15 — Streaming and scalability performance (Step 12)
Script: [src/benchmark/stream_bench.py](src/benchmark/stream_bench.py). All runs on one laptop in WSL 2 (32 logical CPUs, 11 GiB RAM), Spark `local[N]` mode, single Kafka broker. Benchmark topics have 16 partitions. Throughput runs start a **fresh Spark process per configuration**, process a pre-loaded topic with `Trigger.AvailableNow` and write to Spark's `noop` sink (measures processing, not output I/O), using the **same transformations as the production jobs**: `ingest` = Step 8 (parse, validate, 1-hour event-time windows with watermark) and `features` = Step 9 (plus calendar join and per-household stateful features in Python).

#### 12a. Kafka and producer capacity

| Component | Throughput | Notes |
|---|---|---|
| Kafka broker, write (`kafka-producer-perf-test`) | **258,800 msg/s** (61.7 MB/s) | 1M × 250-byte records, `acks=all`, idempotent, lz4, same settings as our producer |
| Kafka broker, read (`kafka-consumer-perf-test`) | **157,800 msg/s** overall; **328,100 msg/s** fetch rate | the overall figure includes 3.3 s of consumer-group start-up |
| Our Python producer (`replay.py --speedup 0`) | **133,500–150,800 events/s** | 64K–523K real events; excludes CSV loading. The earlier ~9.5K/s figure (Step 8) was a 4,850-event run dominated by connection set-up |

#### 12b. Spark throughput vs data size (8 cores, 28 days of Jan 2013)

| Blocks | Households | Events | `ingest` time → rows/s | `features` time → rows/s |
|---|---|---|---|---|
| 1 | 48 | 64,463 | 10.96 s → 5,881 | 10.29 s → 6,264 |
| 2 | 98 | 131,656 | 11.72 s → 11,230 | 12.43 s → 10,593 |
| 4 | 195 | 261,925 | 12.75 s → 20,542 | 17.16 s → 15,259 |
| 8 | 389 | 522,535 | 15.38 s → 33,964 | 23.38 s → 22,353 |

#### 12c. Spark throughput vs cores (8 blocks, 522,535 events)

| Cores | `ingest` rows/s | speedup | efficiency | `features` rows/s | speedup | efficiency |
|---|---|---|---|---|---|---|
| 1 | 13,911 | 1.00 | 1.00 | 8,350 | 1.00 | 1.00 |
| 2 | 20,239 | 1.45 | 0.72 | 12,808 | 1.53 | 0.76 |
| 4 | 29,880 | 2.15 | 0.54 | 17,862 | 2.14 | 0.54 |
| 8 | 33,964 | 2.44 | 0.30 | 22,353 | 2.68 | 0.34 |
| 16 | 34,355 | 2.47 | 0.15 | 23,942 | 2.87 | 0.18 |

#### 12d. End-to-end latency (live paced producer → features computed; `features` pipeline, 8 cores)

| Load | Batch interval | Batches | Mean / max batch time | Latency p50 | p95 | max |
|---|---|---|---|---|---|---|
| 1 block, 475 events/s | 1 s | 37 | 0.82 / 1.72 s | **1.51 s** | 2.36 s | 3.47 s |
| | 2 s | 21 | 0.81 / 1.71 s | 2.00 s | 2.92 s | 3.84 s |
| | 5 s | 9 | 0.89 / 1.85 s | 3.66 s | 5.87 s | 7.06 s |
| | 10 s | 4 | 1.14 / 1.84 s | 6.37 s | 10.76 s | 11.98 s |
| 8 blocks, ~3,700 events/s | 1 s | 32 | 1.08 / 1.87 s | **1.86 s** | 2.54 s | 3.21 s |
| | 2 s | 21 | 1.11 / 1.97 s | 2.24 s | 3.19 s | 4.14 s |
| | 5 s | 9 | 1.57 / 4.14 s | 4.18 s | 7.29 s | 9.32 s |
| | 10 s | 5 | 1.60 / 2.23 s | 6.91 s | 11.41 s | 12.32 s |

All events sent were processed in every run (18,432 and 149,271 respectively): no backlog built up.

#### Findings
1. **Spark stateful processing is the bottleneck, not Kafka.** Kafka accepts ~259K msg/s and serves ~328K msg/s; our Python producer reaches ~150K events/s; Spark reaches 34K rows/s (`ingest`) and 22K rows/s (`features`) in these single-batch runs. The per-household Python feature logic is the slowest stage, roughly 7–10× below Kafka.
2. **Processing time grows linearly with households, on top of a fixed start-up cost.** Going from 48 to 389 households (8× the data) increases `features` time only from 10.3 s to 23.4 s. A linear fit gives a **fixed cost of ~9–10 s** per cold run (query planning, code generation, Kafka consumers, Python workers, state store set-up) and a **marginal rate of ~35–42K rows/s for `features` and ~100K rows/s for `ingest`**. Because households are independent (state is keyed per household), adding meters adds work linearly with no blow-up; the headline rows/s figures understate steady-state speed for small runs.
3. **Adding cores helps up to ~4–8, then flattens: Amdahl's law.** 16 cores give only 2.9× (`features`) and 2.5× (`ingest`). Amdahl's law with a **~30% non-parallel share** fits the `features` curve closely (predicted 1.53× / 2.09× / 2.55× at 2 / 4 / 8 cores vs measured 1.53× / 2.14× / 2.68×); `ingest` fits ~35%. The non-parallel share is mainly the fixed per-batch cost above (driver-side planning and coordination). Likely further limits on a laptop: the 32 logical CPUs are hyper-threads sharing fewer physical cores and one thermal budget. **Only one machine was tested**; scaling across a cluster would reduce per-node load but not the per-batch fixed cost.
4. **Latency ≈ half the batch interval + batch processing time.** This simple model matches every low-load run: 0.5 + 0.82 ≈ 1.3 s (measured p50 1.51 s), 1 + 0.81 ≈ 1.8 s (2.00), 2.5 + 0.89 ≈ 3.4 s (3.66), 5 + 1.14 ≈ 6.1 s (6.37). The batch interval is the main latency lever (confirming the Step 8 observation); the **floor is ~1 s of processing per micro-batch**, so this micro-batch design cannot reach sub-second latency. Spark's experimental continuous mode does not support the stateful operations used here.
5. **8× more load costs little latency.** At ~3,700 events/s the 1 s-interval p50 rises only from 1.51 s to 1.86 s (p95 2.54 s). Batches then take slightly longer than the 1 s interval (mean 1.08 s), so Spark runs them back to back (32 batches in 40 s); the stream stays stable with no growing backlog.
6. **Putting the rate in context.** A smart meter sends one reading per half-hour (1/1800 per second), so 3,700 events/s sustained is the real-time load of **~6.7 million meters**, handled here with p95 latency of 2.5 s on one laptop. The marginal `features` rate (~35K rows/s) corresponds to ~60M meters in pure event-rate terms. These are upper bounds: they ignore output writing, live model scoring, and the memory needed to hold 7 days of state for millions of households (~5 KB each, i.e. tens of GB, which would need the RocksDB state store and a cluster).
7. **Possible improvements if more throughput were needed:** implement the per-household logic on the JVM (Scala `transformWithState`) or vectorise it per household instead of looping per reading in Python; use the RocksDB state store for large state; run a multi-broker Kafka and a multi-node Spark cluster.

### Decision 16 — Live alert rule switched to the Step 11 recommendation
The streaming job now raises alerts with the two-tier rule chosen in Decision 14a instead of |z| > 3:
- [src/streaming/features.py](src/streaming/features.py) computes the **log-scale time-of-day z-score** (`z_seasonal_log`) alongside the raw one, and sets `alert` = `"spike"` (single half-hour |z_log| > 6) or `"sustained"` (|z_log| > 4 for this *and* the previous half-hour); `is_anomaly` = an alert was raised. Thresholds are CLI options (`--spike-threshold`, `--sustained-threshold`).
- The "previous half-hour" can fall in an earlier micro-batch, so the per-household **state gains a third field, `last_z_log`**, alongside the binary-encoded history. It is used only when the previous stored reading is exactly 30 minutes earlier.
- [src/analysis/anomaly_eval.py](src/analysis/anomaly_eval.py) now takes `z_seasonal_log` directly from `compute_features`, so the evaluation and the live stream share one code path.
- Tests: 9 unit tests pass, including a spike alert and a moderate rise that alerts only when sustained; a simulation of the stateful function with a fake `GroupState` confirmed the sustained alert fires across a micro-batch boundary.
- **Compatibility:** the state and output schemas changed, so checkpoints from earlier runs cannot be resumed. Live runs therefore default to new folders: checkpoints in `~/spark-checkpoints/live`, outputs in `~/bigdata-output/live/{features,predictions}`. The 2013 training backfill in `~/bigdata-output/features` is left untouched, and the batch scripts (`forecast.py`, `cluster.py`, `feature_summary.py`) still read it.

### Decision 17 — Dashboard: FastAPI backend + React frontend (Step 13)
Streamlit was rejected as too generic for the demo. With the professor's agreement the final system will be containerised with Docker Compose and run on Windows (Docker Desktop); the dashboard is developed in WSL first.

**Backend** ([dashboard/backend/app.py](dashboard/backend/app.py), FastAPI):
- Reads the **live** Parquet output that Spark writes (`~/bigdata-output/live/{features,predictions}`) and the evaluation/benchmark CSVs in `~/bigdata-output/results`. Folders are configurable by environment variables, for Docker.
- Spark's files are immutable once committed, so a background thread loads **only new files** every 2 s (incremental tail); if the folder is cleared (a `--fresh` restart) it starts over. Rows are de-duplicated on read because Spark's `foreachBatch` sink is at-least-once.
- JSON endpoints: `/api/overview` (clock, homes, alerts, forecast accuracy vs persistence on matched pairs, next forecast, readings/s), `/api/demand`, `/api/alerts`, `/api/households[/{id}]`, `/api/results/{forecast,anomaly,clusters,performance}`.
- **Server-sent events** (`/api/stream`) push a version number whenever Spark has written new data, so the browser refetches only then (no fixed polling). The newest half-hour is hidden from the demand trace until all homes' readings have arrived, since a tick can straddle two micro-batches.
- In production the backend also serves the built React files, so the dashboard is a single process.

**Frontend** ([dashboard/frontend](dashboard/frontend), React 19 + Vite 7 + Recharts 3):
- **Design:** a chart recorder on engineering graph paper. Navy "ink" for measured demand, a dashed blue "pen" for forecasts running 30 minutes ahead of the latest reading, amber for spike alerts and carmine for sustained alerts. One typeface (Archivo) used at different widths: condensed for the replay clock and figures, extended for the title. The one animated element is an **odometer-style "readings processed" register** modelled on an electricity meter (last drum red), whose digits roll as Spark writes batches.
- **Live** tab: replay clock and next half-hour forecast; total-demand trace (actual vs forecast) with an alert strip underneath; key figures (readings processed, homes, alerts by type, forecast error vs "repeat the last reading"); alerts feed; click an alert to see that home's readings against its usual time-of-day level, its forecasts and its alerts.
- **Forecasting**, **Alert rules**, **Daily shapes** and **Performance** tabs present the Step 10–12 results (Decisions 11–15) as charts with one-paragraph findings, computed from the CSVs rather than hard-coded.
- Verified in the browser at 800 px and 1440 px widths against the 1–10 Feb 2014 live run: all five tabs render real data with no console errors. Fixes made during review: tabs moved to their own row, a clipped "latest reading" label, a near-invisible baseline line, garbled scatter-plot axis ticks, wrapping table values, and back/forward navigation between tabs.
- **Live-update test** (paced replay of 12 Feb 2014 with Kafka, the Spark stream, the API and the dashboard all running): without any reload, the page switched to "Live" (~36 readings/s), the clock advanced from 13:30 to 21:00 within 6 s, the trace, alert strip and alerts feed grew as batches landed, and the next-forecast panel moved ahead. At the end the register read **24,718 = 20,590 + 2 days × 43 homes × 48 half-hours**, so every reading Spark processed reached the dashboard exactly once. Total-demand forecast error over the 48 h window: 6.5% (vs 9.3% for repeating the last reading).
- Added a "starting" state so the dashboard says it is reading saved output (instead of "waiting for readings") while the API does its first load.

### Decision 18 — Containerised deployment with Docker Compose (professor's suggestion)
Files: [docker-compose.yml](docker-compose.yml), [docker/spark.Dockerfile](docker/spark.Dockerfile), [docker/dashboard.Dockerfile](docker/dashboard.Dockerfile), [.dockerignore](.dockerignore), [README.md](README.md).
- Services: `kafka` (apache/kafka 4.3.1, KRaft; internal listener `kafka:9092` for containers and `localhost:29092` for Windows), `kafka-init` (creates `energy-live`, 8 partitions, 7-day retention, then exits), `spark-stream` (the live feature/alert/forecast job), `producer` (replay, run on demand via `docker compose run`), `dashboard` (React built in a Node stage, served by FastAPI on port 8080).
- Raw data (`data/raw`) and the trained models/results (`output/`, copied from WSL `~/bigdata-output`) are **mounted read-only**, not baked into images. Live output and Spark checkpoints use **Docker volumes** (faster and safer for Spark's file renames than the Windows drive). The Spark–Kafka connector is resolved at image build time.
- `.dockerignore` keeps the ~10 GB `data/` folder out of the build context.
- The images use **Python 3.12** (the most widely supported version), while WSL development used 3.14; the identical results below show the difference does not matter.
- Ports chosen not to clash with the WSL development setup (dashboard 8080, Kafka 29092, Spark UI 4050).
- **Status (2026-09-28):** both images built (~2.3 min), and all services started on Windows Docker Desktop: Kafka healthy, topic created (`kafka-init` exited 0), `spark-stream` and `dashboard` running. Containers then stopped with `docker compose down` (volumes kept).
- **End-to-end check (2026-10-05):** `docker compose up -d`, warm-up replay of 1–8 Feb 2014 at full speed, then a paced live replay of 9–11 Feb, with the dashboard open at http://localhost:8080 (FastAPI serving the built React app). The trace, alerts and forecasts updated live; forecasts started on 8 Feb as expected (first day with 7 days of history). Final register: **22,654 readings = 20,590 (WSL run, 1–10 Feb) + 2,064 (11 Feb)**, so no loss or duplication through the containers. **The alerts were identical to the WSL run** (same homes, times and values, e.g. MAC003851 sustained at 14:30 then spikes 15:00–16:00 on 10 Feb), showing the containerised pipeline reproduces the development results exactly. Total-demand forecast error over the last 48 h: 6.7% vs 9.1% for repeating the last reading. The evaluation tabs read the mounted `output/results` CSVs correctly.

**End-to-end pipeline now demonstrated:** real readings → Kafka (partitioned by household) → Spark Structured Streaming (validation, event-time windows, per-household state, features, live z-score alerts) → Spark MLlib (GBT forecast scored live; K-means shape model refreshed in batch) → Parquet outputs for evaluation and the dashboard.

## 5. Progress Against the Step Plan

<table class="progress">
<tr><th width="4%">#</th><th width="40%">Step</th><th width="18%">Status</th><th width="38%">Notes</th></tr>
<tr><td>1</td><td>Find suitable real datasets</td><td class="done">Done</td><td>5 candidates compared</td></tr>
<tr><td>2</td><td>Compare dataset size/features</td><td class="done">Done</td><td>See Decision 2 table</td></tr>
<tr><td>3</td><td>Select final dataset</td><td class="done">Done</td><td>London Smart Meters</td></tr>
<tr><td>4</td><td>Decide anomaly-detection methodology</td><td class="done">Done</td><td>Z-score + clustering</td></tr>
<tr><td>5</td><td>Decide forecasting methodology</td><td class="done">Done</td><td>GBT / RF regression</td></tr>
<tr><td>6</td><td>Design Kafka event schema</td><td class="done">Done</td><td>See Decision 5</td></tr>
<tr><td>7</td><td>Build Kafka ingestion</td><td class="done">Done</td><td>See Decisions 7–8 and Step 7 verification</td></tr>
<tr><td>8</td><td>Build Kafka to Spark Streaming integration</td><td class="done">Done</td><td>See Decision 9 and Step 8 verification</td></tr>
<tr><td>9</td><td>Implement streaming feature engineering</td><td class="done">Done</td><td>See Decision 10; alert threshold calibration moves to Step 11</td></tr>
<tr><td>10</td><td>Integrate MLlib</td><td class="done">Done</td><td>Forecasting (Decision 11), K-means shapes (Decision 12), live scoring (Decision 13)</td></tr>
<tr><td>11</td><td>Evaluate analytical performance</td><td class="done">Done</td><td>Decision 14: injected-anomaly evaluation, live forecast accuracy, weather test</td></tr>
<tr><td>12</td><td>Evaluate streaming / scalability performance</td><td class="done">Done</td><td>Decision 15: Kafka capacity, data/core scaling, latency</td></tr>
<tr><td>13</td><td>Build final visualization</td><td class="done">Done</td><td>FastAPI + React dashboard, live updates verified (Decision 17); Docker packaging next</td></tr>
<tr><td>14</td><td>Prepare report and 10-minute demo</td><td class="pending">In progress</td><td>Docker Compose deployment verified end to end (Decision 18); report and demo script remain</td></tr>
</table>

## 6. Artifacts Produced So Far

- `data/raw/halfhourly_dataset/halfhourly_dataset/*.csv` — 112 files, real half-hourly household consumption data
- `data/raw/informations_households.csv` — household metadata
- `data/raw/acorn_details.csv`, `uk_bank_holidays.csv`, `weather_daily_darksky.csv`, `weather_hourly_darksky.csv` — supporting data
- This document (`PROJECT_LOG.md`)
- [src/producer/replay.py](src/producer/replay.py) — Kafka event generator (replays real readings as a live-timed stream)
- [src/streaming/ingest_stream.py](src/streaming/ingest_stream.py) — Spark Structured Streaming job: Kafka source, parsing, validation, event-time windows
- [src/streaming/features.py](src/streaming/features.py), [src/streaming/features_stream.py](src/streaming/features_stream.py) — stateful per-household features and live anomaly flags
- [src/analysis/feature_summary.py](src/analysis/feature_summary.py) — summary of feature output and anomaly rates
- [src/ml/forecast.py](src/ml/forecast.py), [src/streaming/forecast_features.py](src/streaming/forecast_features.py) — MLlib forecasting (training, evaluation, shared model inputs)
- [src/ml/cluster.py](src/ml/cluster.py) — MLlib K-means daily-shape clustering and shape anomalies
- [src/analysis/anomaly_eval.py](src/analysis/anomaly_eval.py), [src/analysis/live_forecast_eval.py](src/analysis/live_forecast_eval.py) — Step 11 evaluations
- [src/benchmark/stream_bench.py](src/benchmark/stream_bench.py) — Step 12 throughput and latency benchmarks
- [dashboard/backend/app.py](dashboard/backend/app.py), [dashboard/frontend/](dashboard/frontend) — FastAPI + React dashboard (Step 13)
- [docker-compose.yml](docker-compose.yml), [docker/](docker), [.dockerignore](.dockerignore) — Docker deployment (Decision 18); [README.md](README.md) — how to run it
- Outputs (WSL): `~/bigdata-output/{features,predictions,shape_scores,models,results}` (2013 training backfill and evaluations) and `~/bigdata-output/live/` (live runs); `output/{models,results}` in the project is the copy the Docker containers mount
- [tests/test_features.py](tests/test_features.py) — unit tests for the feature logic and alert rule (9 passing)
- [requirements.txt](requirements.txt), [.gitignore](.gitignore)
- [PROJECT_LOG.pdf](PROJECT_LOG.pdf) — this document as a PDF

## 7. Where to pick up next (as of 2026-10-05)

1. ~~Verify the Docker run end to end~~ → done (Decision 18).
2. **Step 14:** submitted the recorded demo, the source code with a step-by-step README, and the report.
3. ~~Regenerate `PROJECT_LOG.pdf`~~ → done (2026-10-05).

## 8. Open Questions / Things to Revisit

- Optional live grid-level data feed (EIA/ENTSO-E/National Grid ESO) alongside the replayed stream: not done; a possible extension.
- ~~Exact window sizes for the rolling z-score~~ → 7 days chosen (Decision 10).
- ~~Anomaly alert rule~~ → chosen in Step 11 (Decision 14a): two tiers on the log time-of-day z-score (2 in a row > 4, or single > 6). Now live in the stream (Decision 16).
- ~~Whether weather features improve forecast accuracy~~ → no (Decision 14c).
- Known limitations worth stating as future work: only one data block (49 households, nearly all one Acorn group); shape clustering ignores day of week, so regular weekend routines get flagged (Decision 12); no seasonal retraining; the per-household Python step limits throughput (a JVM implementation or vectorised code would be faster, Decision 15); tested on one machine only.

## 9. Glossary

| Term | Meaning in this project |
|---|---|
| **Kafka topic / partition / key** | A topic is a named stream of messages (`energy-live`). It is split into partitions that can be read in parallel; messages with the same key (here the household id) always go to the same partition, so one home's readings stay in order. |
| **KRaft** | Kafka's built-in way of managing the cluster, replacing the older ZooKeeper service. |
| **Idempotent producer** | A Kafka producer setting that stops retried sends from creating duplicate messages. |
| **Structured Streaming** | Spark's streaming API: a stream is treated as a table that keeps growing, processed in small **micro-batches**. |
| **Micro-batch / trigger interval** | Spark collects whatever arrived in the last few seconds (the trigger interval, 5 s by default here) and processes it as one batch. |
| **Event time vs processing time** | Event time is when a reading happened (its timestamp); processing time is when Spark sees it. Windows here use event time. |
| **Watermark** | How long Spark waits for late events (1 hour here). Data older than the newest event time minus the watermark is treated as too late and dropped from window totals. |
| **Checkpoint** | Files where Spark saves its progress (Kafka offsets and state), so a restarted job carries on exactly where it stopped. |
| **Stateful processing** | Keeping memory between micro-batches: here, each home's last 7 days of readings (`applyInPandasWithState`). |
| **`foreachBatch` / at-least-once** | `foreachBatch` lets custom code (writing Parquet, live forecasting) run on each micro-batch. After a crash a batch can run again, so output may be written twice (at-least-once); readers de-duplicate. |
| **Stream-static join** | Joining the live stream with a small fixed table (the bank-holiday calendar). |
| **Lag feature** | An earlier reading of the same home used as a model input, e.g. `lag_48` = the reading at the same time yesterday. |
| **z-score** | How many standard deviations a reading is from what is normal. The **time-of-day z-score** compares it with the home's usual use at that half-hour; the **log-scale** version works on log(1 + kWh) to tame very large spikes. |
| **Spike / sustained alert** | The final alert rule: one half-hour with log z > 6 (spike), or two half-hours in a row with log z > 4 (sustained). |
| **Injected anomalies** | Fake anomalies of known size and time added to real readings, so detection rates can be measured despite having no labelled faults. |
| **MLlib PipelineModel** | A saved chain of Spark ML steps (feature encoding + model) that can be loaded and applied to new data, including inside a stream. |
| **GBT / Random forest / Linear regression** | The three MLlib regression models compared. GBT (gradient-boosted trees) builds trees one after another, each correcting the last; random forest averages many independent trees. |
| **Persistence / seasonal naive baselines** | Simple forecasts to beat: "the next reading equals the current one" (persistence), or "the same as at this time yesterday / last week" (seasonal naive). |
| **Forecast horizon** | How far ahead a forecast looks: here 1–4 half-hours (30–120 minutes). |
| **MAE / RMSE** | Average size of the error in kWh; RMSE weighs large errors more heavily. |
| **WAPE / aggregate WAPE** | Total absolute error divided by total actual usage (works with zero readings). Aggregate WAPE first adds up all homes per half-hour, measuring how well *total* demand is forecast. |
| **sMAPE** | A symmetric percentage error, bounded even when readings are near zero. |
| **K-means / silhouette** | K-means groups days into k clusters with similar shapes; the silhouette score measures how cleanly the clusters separate and was used to choose k = 2. |
| **Throughput / latency (p50, p95)** | Throughput = readings processed per second. Latency = delay from sending a reading to its result; p50 is the median, p95 the value 95% of readings beat. |
| **Amdahl's law** | If part of a job cannot run in parallel, adding cores cannot speed it up beyond a limit. Here ~30% of each batch is serial, so 16 cores give under 3×. |
| **Server-sent events (SSE)** | A one-way channel from the API to the browser, used to say "new data arrived" so the dashboard refreshes only then. |
| **Docker Compose / volume / bind mount** | Compose starts several containers together from one file. A volume is storage Docker manages (live output, checkpoints); a bind mount shares a folder from the host (raw data, models). |

## 10. Change History

| Date | Work |
|---|---|
| 2026-09-14 | Steps 1–6: dataset chosen and acquired, anomaly and forecasting methods decided, Kafka event schema designed (Decisions 1–6). |
| 2026-09-28 | Forecasting rationale expanded (Decision 4). Steps 7–13: WSL environment, producer, Kafka → Spark, stateful features and alerts, 2013 backfill, MLlib forecasting, clustering and live scoring, evaluation, benchmarks, final alert rule, dashboard, Docker images built (Decisions 7–18). |
| 2026-10-05 | Docker deployment verified end to end (Decision 18). Log reviewed as a learning document: "Project at a glance", "As built" notes on Decisions 2–5 and 10, corrected cross-references, glossary and change history added; PDF regenerated. |

---
*Last updated: 2026-10-05.*
