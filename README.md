# Railway Track Monitoring — Real-Time Stream Pipeline

End-to-end streaming ingestion and Medallion processing pipeline for railway track condition monitoring, built with **Python** and **PySpark Structured Streaming** on the **OnboardEU** dataset (25 HDF5 files, 40 vehicles, 3,563 journeys, ~197M high-frequency sensor readings).

The pipeline replays historical axle-box accelerations as a simulated live stream (a Python producer sending to **Kafka**, replayable at 1x / 10x / 100x speed) and processes it with Spark through **Bronze → Silver / Quarantine → Gold** layers. It can run fully inside **Docker Compose** with a single command. This repository is the local prototype of the first three stages of the project architecture (**Data Source → Ingestion → Stream Processing**); the same logic is designed to move to Azure (see [Azure mapping](#azure-mapping)).

## Architecture

```
OnboardEU HDF5 --(02 replay: Python producer, 1x/10x/100x)--> KAFKA topic "sensor-events" --(03)--> BRONZE
                                                                                                        |
                                                                          (04) validate ----------------+--> QUARANTINE  (rejected rows + rejection_reason)
                                                                                                        |
                                                                                                      SILVER --(05) 1-second windows + KPIs--> GOLD
```

Kafka is the local stand-in for **Azure Event Hubs** (which exposes a Kafka-compatible endpoint): moving to Azure only means changing the `KAFKA_*` environment variables (see [Azure Event Hubs](#azure-event-hubs)). The original file-based mode (`SINK=file`, JSONL files in `stream_buffer/`) still works without Kafka.

| Script | Stage | What it does |
|---|---|---|
| `00_download_data.py` | Data source | Downloads every file of the Zenodo record into `../onboardeu_dataset`. Resumes interrupted downloads (HTTP `Range`) and skips completed files. |
| `01_verify_all_25.py` | Data source | Opens every `.h5` file, counts vehicles / journeys / rows and checks that the schema is identical everywhere. |
| `01_inspect_hdf5.py` | Data source | Prints `dataset_overview.csv` and the structure of the first valid file (groups, attributes, dtype, first rows). |
| `test_spark_setup.py` | Setup (Windows) | Downloads `winutils.exe` / `hadoop.dll` into `hadoop/` and checks that Spark can write Parquet locally. |
| `02_hdf5_replay.py` | Ingestion | Python producer. Reads journeys in chunks of 1,000 rows, adds `replay_id`, `location_id`, `vehicle_id`, `journey_id`, and sends every reading as one JSON message to a **Kafka** topic (`SINK=kafka`) or writes one JSON Lines file per batch to `stream_buffer/` (`SINK=file`). The replay speed is set with `REPLAY_SPEED` (1, 10 or 100 × real time). |
| `03_bronze_stream.py` | Stream processing | Reads the stream from **Kafka** (or from the JSONL files) with an explicit schema and writes Parquet with an `ingestion_time` column (**Bronze**). |
| `04_silver_quarantine_stream.py` | Stream processing | Validates Bronze. Valid rows → **Silver** (with `event_time`), invalid rows → **Quarantine** (with `rejection_reason`). |
| `05_gold_kpi_stream.py` | Stream processing | 1-second tumbling event-time windows → vibration KPIs and an anomaly flag (**Gold**). |
| `check_outputs.py` | Verification | Row count and sample rows for every layer. |
| `settings.py` | Configuration | All settings (paths, sink, replay speed, Kafka) read from environment variables. |
| `run_pipeline.py` | Orchestration | Runs 03 → 04 → 05 → `check_outputs.py` in order (used by the Docker `pipeline` service). |
| `Dockerfile`, `docker-compose.yml` | Docker | Kafka + producer + Spark pipeline in containers. |

## Dataset

**OnboardEU: Urban light rail vehicle-track interaction for infrastructure condition monitoring** — axle-box accelerations with vehicle speed and travelled distance, measured on in-service light rail vehicles.

- One HDF5 file per **location** (25 files, ~10.9 GB in total), one group per **vehicle**, one dataset per **journey**. Metadata is stored as group attributes.
- `distance` is relative to the irregularity at that location (0 = position of the irregularity, or its start for extended ones).
- 10 channels per row: `unixtime_seconds`, `time_seconds`, `left_acc_vz`, `right_acc_vz`, `left_acc_vx`, `right_acc_vx`, `left_acc_vy`, `right_acc_vy`, `speed`, `distance`.

**Citation / license:** Alten, K., Fuchs, A., Groos, J., Heusel, J., Hula, A., Manhart, E., Noll, M.-C., Roth, M., Schmidt-Kastner, M., Struhár, J. (2025). *OnboardEU: Urban light rail vehicle-track interaction for infrastructure condition monitoring* (Version 1.0.0) [Data set]. Zenodo. https://doi.org/10.5281/zenodo.16980643 — licensed under CC BY 4.0. Created by DLR, Austrian Institute of Technology and i4M technologies within the mFUND project OnboardEU, funded by the German Federal Ministry for Digital and Transport (BMDV).

## Run with Docker (recommended)

Needs only **Docker Desktop** (or Docker Engine + Compose v2) — no Python, Java or Hadoop on your machine. Spark, Java and the Kafka connector are inside the image; Kafka runs as a container.

```bash
# 1) once: download one small part of the dataset (~15 MB) into ./onboardeu_dataset
docker compose --profile download run --rm download

# 2) Kafka -> replay producer -> Spark (Bronze, Silver, Quarantine, Gold)
docker compose up --build
```

What happens, in order: Kafka starts → the producer replays the data into the `sensor-events` topic → the `pipeline` service runs Bronze, Silver/Quarantine, Gold and prints the row count of every layer. When you see `PIPELINE FINISHED`, press `Ctrl+C` and run `docker compose down` (add `-v` to also delete the Kafka data and the results).

Useful options (put them in a `.env` file — see `.env.example` — or in front of the command):

| Option | Default | Meaning |
|---|---|---|
| `REPLAY_SPEED` | `100` | `1` = real time, `10` = 10× faster, `100` = 100× faster |
| `TEST_MODE` | `true` | `true` = only 35 batches (35,000 readings); `false` = the whole dataset |
| `MAX_H5_FILES` | `1` | for the `download` service: how many `.h5` files to download (`0` = all 25, ~10.9 GB) |
| `DATASET_DIR` | `./onboardeu_dataset` | use a dataset folder you already have |

```bash
REPLAY_SPEED=10 docker compose up --build        # Linux/macOS/Git Bash
$env:REPLAY_SPEED=10; docker compose up --build  # Windows PowerShell
```

Every `docker compose up` replays again into the same topic, so run `docker compose down` between runs to start from an empty topic. The `pipeline` service wipes its previous results at the start (`RESET_OUTPUT=true`), so its output always reflects the current content of the topic.

Look at the results: the pipeline prints the counts itself; `docker compose --profile export run --rm export` copies the Parquet layers to `./exported_output/`.

Programs on your own machine can reach the same Kafka at `localhost:9094` (for example `KAFKA_BOOTSTRAP=localhost:9094`).

**Troubleshooting**

- *"No completed .h5 files found"* — run step 1 (the download) first, or point `DATASET_DIR` (in `.env`) at the folder where you already downloaded the dataset, e.g. `DATASET_DIR=../onboardeu_dataset`. Lines like `Skipping X.h5: <reason>` above that message tell you why a file could not be opened.
- *Kafka is not healthy / the producer cannot connect* — wait ~30 s and retry; make sure port `9094` is free; `docker compose logs kafka`.
- *The first `docker compose up --build` is slow* — it installs Java and PySpark and downloads the Spark-Kafka connector once; later runs reuse the cache.
- *Out of memory* — give Docker Desktop at least 4 GB of RAM (Settings → Resources).

## Prerequisites (without Docker)

- **Python** 3.9 or newer.
- **Java (JDK)** — PySpark runs on the JVM. Spark 3.x needs Java 8/11/17, Spark 4.x needs Java 17+.
- **A Kafka broker** for `SINK=kafka` (start only Kafka with `docker compose up -d kafka`), or use `SINK=file` (default) with no broker at all.
- **Disk space:** ~11 GB for the full dataset, plus space for the replay output (see [Replay settings](#replay-settings)).
- **Windows only:** `test_spark_setup.py` downloads the Hadoop helper binaries into `hadoop/` (git-ignored). Scripts 03–05 and `check_outputs.py` expect that folder on Windows. On Linux/macOS the `HADOOP_HOME` lines are harmless.

## Quick start (without Docker)

Run everything from the **repository root** (all paths are relative).

```bash
python -m venv venv
# Windows:      venv\Scripts\activate
# Linux/macOS:  source venv/bin/activate
pip install -r requirements.txt

python 00_download_data.py             # ~10.9 GB, resumable (MAX_H5_FILES=1 for just one small file)
python 01_verify_all_25.py             # sanity check of all HDF5 files
python test_spark_setup.py             # once, Windows only

# File mode (no Kafka needed):
python 02_hdf5_replay.py               # simulated live stream -> stream_buffer/
python run_pipeline.py                 # Bronze -> Silver/Quarantine -> Gold -> counts

# Kafka mode (Kafka started with: docker compose up -d kafka):
#   Linux/macOS:  SINK=kafka python 02_hdf5_replay.py
#   PowerShell:   $env:SINK="kafka"; python 02_hdf5_replay.py ; python run_pipeline.py
```

`run_pipeline.py` runs the four steps in order (`03_bronze_stream.py`, `04_silver_quarantine_stream.py`, `05_gold_kpi_stream.py`, `check_outputs.py`); you can also run them one by one.

Every streaming script uses `trigger(availableNow=True)`: it processes everything that is available and then stops, so run the scripts in order again whenever new data arrives. For a continuously running pipeline, replace it with `trigger(processingTime="5 seconds")` and run the stages side by side.

**Re-running:** in file mode each replay gets a new `replay_id`, which is also part of the batch file names, so a repeated replay is ingested as new data. `run_pipeline.py` wipes `local_output/` first (`RESET_OUTPUT=false` keeps it and processes only new data). To start completely from scratch, delete `stream_buffer/` and `local_output/` (including `local_output/checkpoints/`).

## Replay settings

All settings are environment variables (defaults in `settings.py`):

| Variable | Default | Meaning |
|---|---|---|
| `SINK` | `file` | `kafka` = send to a Kafka topic, `file` = JSONL files in `stream_buffer/` |
| `REPLAY_SPEED` | `100` | `1` / `10` / `100` = × real time. The pause after each batch is *(time span of the batch in the data) / REPLAY_SPEED*, capped at `MAX_SLEEP_SECONDS` (2 s). `0` = ignore the timestamps and sleep `SLEEP_SECONDS` (0.5 s) |
| `CHUNK_SIZE` | `1000` | readings per batch |
| `TEST_MODE` | `true` | only `MAX_BATCHES_TEST` (35) batches = 35,000 readings; `false` replays the whole dataset |
| `KAFKA_BOOTSTRAP` | `localhost:9094` | Kafka address (`kafka:9092` inside Docker Compose) |
| `KAFKA_TOPIC` | `sensor-events` | topic name (the Event Hub name on Azure) |
| `DATA_DIR` | `../onboardeu_dataset` | folder with the `.h5` files |

Messages use the `journey_id` as key, so all readings of a journey stay in order within a partition.

A full replay is ~197,000 batches (~197M rows / 1,000). At `REPLAY_SPEED=1` that is real time, so use `10`/`100` for experiments. In file mode it also means ~197,000 files and tens of GB of disk.

## Layers and data contract

All layers are Parquet under `local_output/` (git-ignored), with checkpoints in `local_output/checkpoints/`.

| Layer | Path | Columns |
|---|---|---|
| **Bronze** | `local_output/bronze` | the 14 raw columns (`replay_id`, `location_id`, `vehicle_id`, `journey_id` + the 10 sensor channels) + `ingestion_time` |
| **Silver** | `local_output/silver` | Bronze columns + `event_time` (derived from `unixtime_seconds`) |
| **Quarantine** | `local_output/quarantine` | Bronze columns + `rejection_reason` |
| **Gold** | `local_output/gold` | `replay_id`, `location_id`, `vehicle_id`, `journey_id`, `sample_count`, `avg_speed_ms`, `start_distance_m`, `end_distance_m`, `left_vz_rms`, `right_vz_rms`, `left_vz_peak`, `right_vz_peak`, `left_vz_std`, `right_vz_std`, `window_start`, `window_end`, `peak_zscore`, `is_anomaly_candidate` |

### Validation rules (Silver / Quarantine)

Rules are evaluated in order; the first match decides the `rejection_reason`. Rows without a reason go to Silver.

| # | Condition | `rejection_reason` |
|---|---|---|
| 1 | `location_id`, `vehicle_id`, `journey_id` or `unixtime_seconds` is null | `MISSING_REQUIRED_METADATA` |
| 2 | `left_acc_vz` or `right_acc_vz` is null or NaN | `INVALID_OR_NAN_ACCELERATION` |
| 3 | `speed` is null, NaN, below 0 or above 100 | `OUT_OF_RANGE_SPEED` |

Corrupt JSON lines are read as all-null rows (Spark `PERMISSIVE` mode) and end up in Quarantine under rule 1.

### Gold KPIs

Computed per `(replay_id, location_id, vehicle_id, journey_id)` over 1-second tumbling windows of `event_time`, with a 2-second watermark.

| Column | Definition |
|---|---|
| `sample_count` | number of readings in the window |
| `avg_speed_ms` | mean `speed` (assumed m/s) |
| `start_distance_m` / `end_distance_m` | min / max `distance` in the window |
| `left_vz_rms` / `right_vz_rms` | windowed RMS of the vertical acceleration, `sqrt(mean(x²))` |
| `left_vz_peak` / `right_vz_peak` | `max(abs(x))` |
| `left_vz_std` / `right_vz_std` | sample standard deviation |
| `peak_zscore` | `(max(peak) − max(rms)) / (max(std) + 0.001)` — a peak-deviation score that uses RMS as the baseline (an approximation of a z-score for a roughly zero-mean signal) |
| `is_anomaly_candidate` | `rms > 25` on either side **or** `peak_zscore > 3.5` |

## Known limitations

- **Test-mode sample.** Out of the box only 35,000 of ~197M rows are replayed (see [Replay settings](#replay-settings)).
- **Gold watermark is global.** One 2-second watermark covers the whole stream, not each journey. The last ~2–3 seconds of a stream are only emitted once later data advances the watermark, and when journeys with older timestamps arrive in a later micro-batch than journeys with newer timestamps (e.g. different dates or vehicles), their windows are treated as late data and dropped. For a full replay, compute Gold as a batch job over Silver or process journeys separately.
- **`event_time` has whole-second precision** (`from_unixtime` drops fractional seconds).
- **Thresholds are heuristic.** `rms > 25`, `peak_zscore > 3.5` and the speed range 0–100 are initial values that still need calibration. The units of acceleration and speed should be confirmed in the dataset's `general_metadata.toml`.
- **Validation scope.** Only metadata, vertical accelerations (`vz`) and speed are checked; `vx`, `vy` and `distance` are not.
- **Dataset metadata is not streamed.** The irregularity description stored in the HDF5 group attributes could serve as ground truth to evaluate `is_anomaly_candidate`.

## Azure mapping

The local prototype maps onto the planned Azure architecture as follows:

| Azure target | Local prototype | What changes |
|---|---|---|
| Azure Event Hubs (Kafka-compatible endpoint) | Kafka container (`SINK=kafka`) | only the `KAFKA_*` variables change, no code change (see below) |
| Azure Databricks (Spark Structured Streaming) | PySpark `local[*]` | same transformations; drop the `HADOOP_HOME` lines and `.master("local[*]")` |
| ADLS Gen2 (bronze / silver / gold) | `local_output/bronze`, `silver`, `gold` | `abfss://` paths for data and checkpoints |
| Synapse SQL / Apache Superset | — | read the Gold layer (schema above) |
| Apache Airflow | scripts run by hand | one task per script in a single DAG |

### Azure Event Hubs

Event Hubs speaks the Kafka protocol (Standard tier or higher), so the same producer (`02`) and the same Spark source (`03`) work against it. The Event Hub name is the topic and the connection string is the SASL password:

```bash
SINK=kafka
KAFKA_BOOTSTRAP=<namespace>.servicebus.windows.net:9093
KAFKA_TOPIC=<event-hub-name>
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME='$ConnectionString'
KAFKA_SASL_PASSWORD='<Event Hubs connection string>'
```

Keep the connection string in a secret store (Key Vault / Databricks secret scope), never in Git. On Databricks the Kafka connector is built in and the code detects it (`DATABRICKS_RUNTIME_VERSION`).
