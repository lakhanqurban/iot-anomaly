<div align="center">

# 🏭 IoT Sensor Data Processing System

**Real-time anomaly detection for manufacturing sensor data on Google Cloud**

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Apache Beam](https://img.shields.io/badge/Apache%20Beam-2.50%2B-D22128?logo=apache&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-Pub%2FSub%20%E2%80%A2%20Dataflow%20%E2%80%A2%20BigQuery-4285F4?logo=googlecloud&logoColor=white)
![Streaming](https://img.shields.io/badge/Streaming-Events%2Fmin-00C7B7)
![Tests](https://img.shields.io/badge/Tests-19%20passed-22C55E)
![ML](https://img.shields.io/badge/ML-Isolation%20Forest%20%F0%9F%A4%96-7C3AED)
![Docker](https://img.shields.io/badge/Docker-Local%20CI-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-yellow)

</div>

---

## 📖 Overview

Modern manufacturing equipment emits massive streams of telemetry. This project
builds a **scalable, cloud-native system** that ingests those sensor logs,
validates them against a schema, and flags **anomalies in real time** — so
equipment failures are caught before they become unplanned downtime.

The pipeline is designed around a simple, production-proven pattern:

> **📡 Ingest → 🛡️ Validate → 🔍 Detect → 🗄️ Store → 🚨 Dead-letter**

| Stage | Technology | What happens |
|-------|-----------|--------------|
| 📡 **Ingest** | Google Cloud **Pub/Sub** | Manufacturing equipment pushes JSON sensor logs to the `sensors` topic (1M+ events/min capable). |
| 🛡️ **Validate** | **Apache Beam** (Dataflow) | Schema checks: required fields, types, timestamp format. Invalid payloads are routed to a dead-letter queue. |
| 🔍 **Detect** | z-score + optional **ML** | Readings beyond **±3 standard deviations** are flagged; an Isolation Forest (offline or **Vertex AI**-served) adds an ML verdict. |
| 🗄️ **Store** | **BigQuery** | Every enriched record (with `z_score`, `anomaly`, `ml_anomaly`) lands in `sensor_dataset.sensors_ingest`. |
| 🚨 **Dead-letter** | Pub/Sub / BigQuery | Rejected or failed records are preserved with `raw`, `errors[]`, and `stage` for full audibility. |

**Why it matters**: a thermometer running hot is a maintenance call; a z-score of
`+6.5` is a bearing about to fail. This system tells the two apart continuously,
at any message rate, without dropping a single event.

---

## ✨ Features

- ⚡ **Streaming-first**: Pub/Sub → Dataflow → BigQuery, fully stateless and horizontally scalable.
- 🔍 **Anomaly detection**: statistical z-score (`>3σ`) with **per-sensor baselines** loaded from history.
- 🤖 **ML innovation**: Isolation Forest anomaly detection — trained offline from history, or served on **Vertex AI** (fail-open so records are never dropped).
- 🛡️ **Schema validation** + **dead-letter queue** for invalid and failed records (Pub/Sub topic, BigQuery table, or file).
- 🧪 **Test-ready**: 19 tests including an end-to-end pipeline run on the DirectRunner, no GCP required.
- 🐳 **Docker local stack**: Pub/Sub emulator + simulator + pipeline via one `docker compose up`.
- 🔧 **Zero hard-coded config**: everything cloud-related is driven by placeholders in `.env` (see `.env.example`).

---

## 🏗️ Architecture

```
                         ☁️ Google Cloud Platform
┌───────────────────────────────────────────────────────────────────────────────┐
│                                                                               │
│  🏭 Sensor fleet ──▶ 📡 Pub/Sub   ──▶ ⚙️ Dataflow (Apache Beam)               │
│                       (sensors)     │                                          │
│                                     │  ReadPubSub                             │
│                                     ▼                                          │
│                              ┌──────────────────┐      ┌────────────────────┐  │
│                              │ ParseAndValidate │      │                    │  │
│                              │  (schema check)  │ ───▶ │  BigQuery          │  │
│                              └───────┬──────────┘ good  │  sensors_ingest   │  │
│                                      │ error           └────────────────────┘  │
│                                      ▼                                          │
│                              ┌──────────────────┐      ┌────────────────────┐  │
│                              │ DetectAnomaly    │      │  Pub/Sub          │  │
│                              │  z-score + ML    │ ───▶ │  sensors_dlq      │  │
│                              └──────────────────┘ bad   │  (dead-letter)    │  │
│                                                          └────────────────────┘  │
└───────────────────────────────────────────────────────────────────────────────┘
```

---

## 🧰 Tech Stack

| Layer | Tool |
|-------|------|
| Processing | **Python 3.10+**, **Apache Beam 2.50+** (DataflowRunner / DirectRunner) |
| Ingest | Google Cloud **Pub/Sub** |
| Compute | **Dataflow** streaming with auto-scaling (`THROUGHPUT_BASED`) |
| Storage | **BigQuery** (streaming inserts) + **GCS** (Dataflow staging) |
| ML | **scikit-learn Isolation Forest**, **Vertex AI** endpoint (optional) |
| Local testing | **Docker** + Pub/Sub emulator, pytest, DirectRunner |

---

## 📁 Repository layout

```
.
├── beam/
│   ├── pipeline.py           # 📡 pipeline: ingest → validate → detect → sink
│   ├── config.py             # ⚙️ options + env/.env-driven cloud resolution
│   ├── schema.py             # 📋 validation rules + BigQuery schemas
│   ├── anomaly_detection.py  # 🔍 z-score detector
│   └── vertex_ai_anomaly.py  # 🤖 Isolation Forest / Vertex AI backends
├── scripts/
│   ├── setup_gcp.py          # 🏗️ provision/enable all GCP resources (idempotent)
│   ├── deploy_dataflow.py    # 🚀 launch the streaming Dataflow job from .env
│   ├── setup_pubsub.py       # 📡 topic/subscription setup (emulator)
│   ├── simulator.py          # 🧪 generate + publish test sensor messages
│   └── make_history.py       # 📈 generate history for ML training / baselines
├── tests/                    # ✅ schema, z-score, ML, end-to-end pipeline tests
├── data/                     # 📂 generated artifacts (gitignored)
├── .env.example              # 🔑 cloud config template with placeholders
├── setup.py                  # 📦 Dataflow package bundling (--setup_file)
├── Dockerfile, docker-compose.yml  # 🐳 local stack
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites

- Python 3.10+ · `pip install -r requirements.txt`
- _(cloud only)_ a GCP project with a **linked billing account** — see [Cloud configuration](#cloud-configuration).

### Run locally (no GCP)

```bash
python scripts/simulator.py --output data/sample_logs.jsonl --records 1000
python -m beam.pipeline --mode=local --sink=file \
    --output_file=data/out.jsonl --dlq_file=data/dlq.jsonl \
    --input_file=data/sample_logs.jsonl --mean=25 --std=5
```

Valid records (with `anomaly=true` for outliers) land in `data/out.jsonl`;
rejected records land in `data/dlq.jsonl`.

### Run with Docker (Pub/Sub emulator)

```bash
docker compose up --build
```

Spins up the emulator, provisions the topic/subscription, publishes ~2000 test
messages (2% anomalies, 0.5% invalid), and the pipeline writes
`data/out.jsonl` / `data/dlq.jsonl`.

### Cloud configuration

Cloud values are read from environment variables (or a local `.env` file) with
placeholders you fill in once:

```bash
copy .env.example .env      # fill in GCP_PROJECT_ID, GCP_REGION, GCP_BUCKET ...
```

Credentials: either `gcloud auth application-default login`, or set
`GOOGLE_APPLICATION_CREDENTIALS` to a service-account JSON key. `.env` is
gitignored so it never leaks secrets, and every CLI flag still overrides the env
value.

> **Billing**: Dataflow / BigQuery / Storage need a billing account linked to the
> project. If you see `The billing account for the owning project is disabled in
> state absent`, link one at
> https://console.cloud.google.com/billing/linkedaccount?project=&lt;PROJECT_ID&gt;.

### Run on cloud (Dataflow streaming)

```bash
python scripts/setup_gcp.py          # one-time: APIs, bucket, topics, dataset
python scripts/deploy_dataflow.py    # launch the streaming job (.env driven)
```

`deploy_dataflow.py` builds the equivalent full command, for reference:

```bash
python -m beam.pipeline \
    --mode=cloud --runner=DataflowRunner \
    --project=$GCP_PROJECT_ID --region=$GCP_REGION --streaming \
    --temp_location=gs://$GCP_BUCKET/tmp --staging_location=gs://$GCP_BUCKET/staging \
    --setup_file=setup.py --requirements_file=requirements.txt --save_main_session \
    --input_subscription=projects/$GCP_PROJECT_ID/subscriptions/sensors-sub \
    --output_table=$GCP_PROJECT_ID:sensor_dataset.sensors_ingest \
    --dlq_mode=pubsub --dlq_topic=projects/$GCP_PROJECT_ID/topics/sensors_dlq \
    --autoscaling_algorithm=THROUGHPUT_BASED \
    --num_workers=1 --max_num_workers=5 \
    --worker_machine_type=e2-medium --disk_size_gb=30
```

---

## 🧪 Testing & Results

The suite runs **entirely locally** (DirectRunner, file sinks — no GCP needed):

```bash
python -m pytest tests -v
```

| Test file | Coverage |
|-----------|----------|
| `tests/test_schema.py` | Required fields, type checks, timestamp format, malformed JSON |
| `tests/test_anomaly_detection.py` | z-score threshold behavior, per-sensor baselines, Isolation Forest training/detection |
| `tests/test_pipeline.py` | End-to-end pipeline: valid / anomalous / invalid ordering + dead-letter path, ML backend enabled |

### ✅ Results — live on Google Cloud (`iotsen`, us-east1)

Streaming Dataflow run in production shape: **5,000 telemetry messages** published
to Pub/Sub `sensors` (2% injected anomalies, 0.5% schema-broken), consumed and
written to BigQuery in real time.

| Metric | Result |
|--------|--------|
| Valid records in `sensor_dataset.sensors_ingest` | **4,978** |
| Anomalies flagged by z-score (`\|z\| > 3`) | **116** |
| Anomalies flagged by ML (Isolation Forest) | **108** |
| Invalid messages routed to dead-letter (`sensors_dlq`) | **22** |
| DLQ reasons observed | `invalid_json` · `missing_field` · `bad_type` ✅ |
| Dataflow job state | **RUNNING**, Streaming Engine, auto-scaled |

Example flagged reading (live): `sensor-005 → 54.95°C → z = +5.99 → anomaly: true, ml_anomaly: true`.

Local run (DirectRunner, reproducible — no GCP): **300** messages →
**299** valid, **13** z-score anomalies, **1** dead-letter, **19/19** tests passing.

Every enriched record carries `sensor_id`, `temp`, `z_score`, `anomaly`,
`ml_anomaly`, `ml_score`, and the original `raw` payload for auditing.

---

## 🔍 Anomaly Detection

`beam/anomaly_detection.py` flags a reading when `|z| > 3`, where
`z = (value − mean) / std`. Baselines default to `mean=25, std=5` (temp, °C) and
can be overridden **per sensor** from historical stats:

```bash
python scripts/make_history.py --output data/history.jsonl
# data/sensor_stats.json:  {"sensor-001": {"mean": 25.1, "std": 4.8}}
python -m beam.pipeline --mode=local ... --sensor_stats data/sensor_stats.json
```

Example: a sensor that normally runs at 25°C with σ=0.5 vs. one at 60°C with
σ=1.0 is evaluated against *its own* baseline — so each machine's normal
operating envelope is respected (`tests/test_anomaly_detection.py`).

## 🚨 Error Handling (Dead-letter queue)

- `ParseAndValidate` rejects schema-invalid messages.
- Exceptions inside `DetectAnomaly` are caught and forwarded identically.
- Both routes merge into a `Flatten` → dead-letter sink (`--dlq_mode`):
  `pubsub` (topic), `bigquery` (table), `file` (JSONL), or `log`.
- Every DLQ record preserves `raw`, `errors[]`, `stage`, and `timestamp`.

## 📊 Logging

Beam-integrated: rejections and processing errors go through `logging` (visible
in Dataflow worker logs); per-record debug metrics
(`sensor / temp / z / anomaly`) can be enabled with `--logging_level=DEBUG`.

## 📈 Scalability — designed for 1M+ events/min

- **Stateless, parallelizable `ParDo`s** — validation and z-score need two doubles
  per record, so throughput scales linearly with workers.
- **Dataflow auto-scaling**: `--autoscaling_algorithm=THROUGHPUT_BASED`,
  `--max_num_workers=N` grows/shrinks the worker pool with backlog.
- **Pub/Sub sub-splitting** + **BigQuery streaming inserts** with automatic batching.
- **Per-sensor baselines** read once at startup (tiny side input), keeping workers stateless.

## 🤖 Innovation: ML anomaly detection (Vertex AI)

Beyond fixed z-score baselines, `beam/vertex_ai_anomaly.py` adds an
**Isolation Forest** detector that learns each sensor's normal manifold:

```bash
python scripts/make_history.py --output data/history.jsonl
python -m beam.pipeline --mode=local ... --use_ml \
    --ml_method=isolation_forest --ml_history=data/history.jsonl
```

Or call a served endpoint on **Vertex AI** (fail-open when unreachable):

```bash
python -m beam.pipeline --mode=cloud ... --use_ml --ml_method=vertex_ai \
    --vertex_endpoint=projects/$GCP_PROJECT_ID/locations/us-central1/endpoints/123 \
    --vertex_location=us-central1
```

Both backends expose `detect(record) → (is_anomaly, score)`, so the statistical
stage always acts as a fallback — **ML never drops a record**.

---

<div align="center">

Made with 🐍 **Apache Beam**, ☁️ **Google Cloud**, and a healthy obsession with
catching failures before they cost a production line. Built as **Task 4** of the
cloud engineering track.

</div>
