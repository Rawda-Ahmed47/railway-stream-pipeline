"""Runs the whole processing chain in order: Bronze -> Silver/Quarantine -> Gold -> check.

Used by the Docker `pipeline` service, but it works locally too:  python run_pipeline.py

By default the previous outputs in local_output/ are wiped first (RESET_OUTPUT=true), so every
run reads the whole Kafka topic / stream_buffer again and the result is reproducible.
Set RESET_OUTPUT=false to keep the outputs and checkpoints and process only new data.
"""

import os
import shutil
import subprocess
import sys

OUTPUT_DIR = "local_output"
STEPS = [
    "03_bronze_stream.py",
    "04_silver_quarantine_stream.py",
    "05_gold_kpi_stream.py",
    "check_outputs.py",
]


def reset_output(path=OUTPUT_DIR):
    if not os.path.isdir(path):
        return
    for name in os.listdir(path):
        full = os.path.join(path, name)
        if os.path.isdir(full):
            shutil.rmtree(full)
        else:
            os.remove(full)


def main():
    if os.getenv("RESET_OUTPUT", "true").strip().lower() in ("1", "true", "yes", "y"):
        print(f"Cleaning previous results in {OUTPUT_DIR}/ (RESET_OUTPUT=false to keep them)")
        reset_output()

    for step in STEPS:
        print(f"\n=== {step} ===", flush=True)
        result = subprocess.run([sys.executable, step])
        if result.returncode != 0:
            print(f"\nFAILED at {step} (exit code {result.returncode})", flush=True)
            sys.exit(result.returncode)

    print("\nPIPELINE FINISHED: Bronze, Silver, Quarantine and Gold are ready.", flush=True)


if __name__ == "__main__":
    main()
