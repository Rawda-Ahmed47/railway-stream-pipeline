
# Railway Track Monitoring — Real-Time Stream Pipeline

End-to-end streaming ingestion and Medallion processing pipeline built with **Python** and **PySpark Structured Streaming** on the **OnboardEU** railway sensor dataset (25 HDF5 files, 40 vehicles, 3,563 journeys, ~197M high-frequency sensor readings).

## Pipeline Architecture & Scripts

1. **`00_download_data.py` & `01_verify_all_25.py`**Downloads the OnboardEU HDF5 dataset from Zenodo with resume support and validates schema consistency across all 25 files.
2. **`02_hdf5_replay.py`**Simulates real-time sensor telemetry by chunking HDF5 journeys into timestamped JSONL event streams (`replay_id`, `location_id`, `vehicle_id`, `journey_id`, plus 10 sensor channels).
3. **`03_bronze_stream.py` (Bronze Layer)**Ingests raw streaming events into Parquet with `ingestion_time` metadata.
4. **`04_silver_quarantine_stream.py` (Silver & Quarantine Layers)**Validates required metadata, checks for `NaN`/null accelerations and out-of-range speeds, routes invalid records to `quarantine/` with a `rejection_reason`, and parses `event_time` for clean `silver/` records.
5. **`05_gold_kpi_stream.py` (Gold Layer)**
   Applies 1-second event-time windowing with a 2-second watermark, computes vertical vibration **Rolling RMS**, **Peak**, **Standard Deviation**, and **Peak Z-Score**, and flags `is_anomaly_candidate` segments.
