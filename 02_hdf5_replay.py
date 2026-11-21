import glob
import os
import time
from datetime import datetime
import h5py
import pandas as pd

# مسار فولدر الداتا الأصلي وفولدر استقبال البث المؤقت
DATA_DIR = os.path.join("..", "onboardeu_dataset")
STREAM_BUFFER_DIR = "stream_buffer"
os.makedirs(STREAM_BUFFER_DIR, exist_ok=True)

# إعدادات البث (عدد الصفوف في كل دفعة وسرعة المحاكاة)
CHUNK_SIZE = 1000  # كل ملف JSON هيمثل دفعة فيها 1000 قراءة
SLEEP_SECONDS = 0.5  # نص ثانية بين كل دفعة والتانية لمحاكاة البث الحي
MAX_BATCHES_TEST = 35  # حد أقصى للتجربة حالياً عشان الهارد ما يتمليش


def get_completed_h5_files():
    """جلب قائمة ملفات HDF5 اللي اكتمل تحميلها فعلياً"""
    valid_files = []
    for f_path in sorted(glob.glob(os.path.join(DATA_DIR, "*.h5"))):
        try:
            with h5py.File(f_path, "r"):
                valid_files.append(f_path)
        except OSError:
            # تجاهل أي ملف لسه بيتحمل في الخلفية
            continue
    return valid_files


def run_replay(test_mode=True):
    replay_id = f"replay_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    h5_files = get_completed_h5_files()

    if not h5_files:
        print("No completed .h5 files found yet.")
        return

    print(f"Starting Stream Replay | ID: {replay_id}")
    print(f"Available completed .h5 files: {len(h5_files)}")
    batch_counter = 0

    for file_path in h5_files:
        file_name = os.path.basename(file_path)
        location_id = file_name.replace(".h5", "")

        with h5py.File(file_path, "r") as f:
            for vehicle_id in f.keys():
                group = f[vehicle_id]

                for journey_id in group.keys():
                    dataset = group[journey_id]
                    total_rows = dataset.shape[0]
                    print(
                        f"\nStreaming -> Location: {location_id} | Vehicle: {vehicle_id} | Journey: {journey_id} ({total_rows} rows)"
                    )

                    # قراءة الرحلة على دفعات صغيرة (Chunks)
                    for start_idx in range(0, total_rows, CHUNK_SIZE):
                        end_idx = min(start_idx + CHUNK_SIZE, total_rows)
                        chunk_df = pd.DataFrame(dataset[start_idx:end_idx])

                        # إضافة بيانات التعريف لكل صف
                        chunk_df.insert(0, "journey_id", journey_id)
                        chunk_df.insert(0, "vehicle_id", vehicle_id)
                        chunk_df.insert(0, "location_id", location_id)
                        chunk_df.insert(0, "replay_id", replay_id)

                        # حفظ الدفعة كملف JSON Lines في مسار البث
                        batch_counter += 1
                        batch_filename = (
                            f"batch_{replay_id}_{batch_counter:05d}_{location_id}_{journey_id}.jsonl"
                        )
                        batch_path = os.path.join(STREAM_BUFFER_DIR, batch_filename)

                        chunk_df.to_json(batch_path, orient="records", lines=True)
                        print(
                            f"  [Batch {batch_counter}] Sent rows {start_idx} to {end_idx} -> {batch_filename}"
                        )

                        if test_mode and batch_counter >= MAX_BATCHES_TEST:
                            print(
                                f"\nTest mode limit reached ({MAX_BATCHES_TEST} batches). Replay stopped."
                            )
                            return

                        time.sleep(SLEEP_SECONDS)


if __name__ == "__main__":
    # تشغيل في وضع التجربة (MAX_BATCHES_TEST دفعة فقط) للتأكد من سلامة البث
    run_replay(test_mode=True)