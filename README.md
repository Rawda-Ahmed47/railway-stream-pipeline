# Railway Track Monitoring — Real-Time Stream Pipeline

End-to-end streaming ingestion and Medallion processing pipeline for railway track condition monitoring, built with **Python** and **PySpark Structured Streaming** on the **OnboardEU** dataset (25 HDF5 files, 40 vehicles, 3,563 journeys, ~197M high-frequency sensor readings).

The pipeline replays historical axle-box accelerations as a simulated live stream and processes them through **Bronze → Silver / Quarantine → Gold** layers. This repository is the local prototype of the first three stages of the project architecture (**Data Source → Ingestion → Stream Processing**); the same logic is designed to move to Azure (see [Azure mapping](#azure-mapping)).

## Architecture

```
OnboardEU HDF5 --(02 replay)--> stream_buffer/*.jsonl --(03)--> BRONZE
                                                                   |
                                          (04) validate -----------+--> QUARANTINE  (rejected rows + rejection_reason)
                                                                   |
                                                                 SILVER --(05) 1-second windows + KPIs--> GOLD
```

| Script | Stage | What it does |
|---|---|---|
| `00_download_data.py` | Data source | Downloads every file of the Zenodo record into `../onboardeu_dataset`. Resumes interrupted downloads (HTTP `Range`) and skips completed files. |
| `01_verify_all_25.py` | Data source | Opens every `.h5` file, counts vehicles / journeys / rows and checks that the schema is identical everywhere. |
| `01_inspect_hdf5.py` | Data source | Prints `dataset_overview.csv` and the structure of the first valid file (groups, attributes, dtype, first rows). |
| `test_spark_setup.py` | Setup (Windows) | Downloads `winutils.exe` / `hadoop.dll` into `hadoop/` and checks that Spark can write Parquet locally. |
| `02_hdf5_replay.py` | Ingestion | Reads journeys in chunks of 1,000 rows and writes each chunk as a JSON Lines file in `stream_buffer/`, adding `replay_id`, `location_id`, `vehicle_id`, `journey_id`. |
| `03_bronze_stream.py` | Stream processing | Raw JSONL → Parquet with an `ingestion_time` column (**Bronze**). |
| `04_silver_quarantine_stream.py` | Stream processing | Validates Bronze. Valid rows → **Silver** (with `event_time`), invalid rows → **Quarantine** (with `rejection_reason`). |
| `05_gold_kpi_stream.py` | Stream processing | 1-second tumbling event-time windows → vibration KPIs and an anomaly flag (**Gold**). |
| `check_outputs.py` | Verification | Row count and sample rows for every layer. |

## Dataset

**OnboardEU: Urban light rail vehicle-track interaction for infrastructure condition monitoring** — axle-box accelerations with vehicle speed and travelled distance, measured on in-service light rail vehicles.

- One HDF5 file per **location** (25 files, ~10.9 GB in total), one group per **vehicle**, one dataset per **journey**. Metadata is stored as group attributes.
- `distance` is relative to the irregularity at that location (0 = position of the irregularity, or its start for extended ones).
- 10 channels per row: `unixtime_seconds`, `time_seconds`, `left_acc_vz`, `right_acc_vz`, `left_acc_vx`, `right_acc_vx`, `left_acc_vy`, `right_acc_vy`, `speed`, `distance`.

**Citation / license:** Alten, K., Fuchs, A., Groos, J., Heusel, J., Hula, A., Manhart, E., Noll, M.-C., Roth, M., Schmidt-Kastner, M., Struhár, J. (2025). *OnboardEU: Urban light rail vehicle-track interaction for infrastructure condition monitoring* (Version 1.0.0) [Data set]. Zenodo. https://doi.org/10.5281/zenodo.16980643 — licensed under CC BY 4.0. Created by DLR, Austrian Institute of Technology and i4M technologies within the mFUND project OnboardEU, funded by the German Federal Ministry for Digital and Transport (BMDV).

## Prerequisites

- **Python** 3.9 or newer.
- **Java (JDK)** — PySpark runs on the JVM. Spark 3.x needs Java 8/11/17, Spark 4.x needs Java 17+.
- **Disk space:** ~11 GB for the dataset, plus space for the replay output (see [Replay settings](#replay-settings)).
- **Windows only:** `test_spark_setup.py` downloads the Hadoop helper binaries into `hadoop/` (git-ignored). Scripts 03–05 and `check_outputs.py` expect that folder on Windows. On Linux/macOS the `HADOOP_HOME` lines are harmless.

## Quick start

Run everything from the **repository root** (all paths are relative).

```bash
python -m venv venv
# Windows:      venv\Scripts\activate
# Linux/macOS:  source venv/bin/activate
pip install -r requirements.txt

python 00_download_data.py             # ~10.9 GB, resumable
python 01_verify_all_25.py             # sanity check of all HDF5 files
python test_spark_setup.py             # once, Windows only

python 02_hdf5_replay.py               # simulated live stream -> stream_buffer/
python 03_bronze_stream.py             # Bronze
python 04_silver_quarantine_stream.py  # Silver + Quarantine
python 05_gold_kpi_stream.py           # Gold
python check_outputs.py                # row counts per layer
```

Every streaming script uses `trigger(availableNow=True)`: it processes everything that is available and then stops, so run the scripts in order again whenever new batches arrive. For a continuously running pipeline, replace it with `trigger(processingTime="5 seconds")` and run the stages side by side.

**Re-running:** each replay gets a new `replay_id`, which is also part of the batch file names, so a repeated replay is ingested as new data. To start completely from scratch, delete `stream_buffer/` and `local_output/` (including `local_output/checkpoints/`).

## Replay settings

Defined at the top of `02_hdf5_replay.py`:

| Setting | Default | Meaning |
|---|---|---|
| `CHUNK_SIZE` | 1000 | Rows per JSONL batch file |
| `SLEEP_SECONDS` | 0.5 | Pause between batches to simulate live data |
| `MAX_BATCHES_TEST` | 35 | Batch limit in test mode (35 × 1,000 = 35,000 rows) |
| `run_replay(test_mode=True)` | `True` | Set to `False` to replay the whole dataset |

A full replay is ~197,000 batch files (~197M rows / 1,000) and takes about 27 hours at the default sleep, plus tens of GB of disk. Lower `SLEEP_SECONDS` or replay a subset of the files for larger experiments.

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
| Azure Event Hubs | `stream_buffer/` JSONL files | `readStream` from Event Hubs instead of `.json(folder)`; `02_hdf5_replay.py` sends events instead of writing files |
| Azure Databricks (Spark Structured Streaming) | PySpark `local[*]` | same transformations; drop the `HADOOP_HOME` lines and `.master("local[*]")` |
| ADLS Gen2 (bronze / silver / gold) | `local_output/bronze`, `silver`, `gold` | `abfss://` paths for data and checkpoints |
| Synapse SQL / Apache Superset | — | read the Gold layer (schema above) |
| Apache Airflow | scripts run by hand | one task per script in a single DAG |
