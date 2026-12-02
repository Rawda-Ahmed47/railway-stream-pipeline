import glob
import os
import sys
import time
from datetime import datetime

import h5py
import pandas as pd

import settings

# مسار فولدر الداتا الأصلي وفولدر استقبال البث المؤقت (وضع الملفات)
DATA_DIR = settings.DATA_DIR
STREAM_BUFFER_DIR = settings.STREAM_BUFFER_DIR

# إعدادات البث (عدد الصفوف في كل دفعة وحد التجربة)
CHUNK_SIZE = settings.CHUNK_SIZE  # كل دفعة فيها 1000 قراءة
SLEEP_SECONDS = settings.SLEEP_SECONDS  # بيتستخدم بس لو REPLAY_SPEED=0
MAX_BATCHES_TEST = settings.MAX_BATCHES_TEST  # حد أقصى لوضع التجربة


def get_completed_h5_files():
    """جلب قائمة ملفات HDF5 اللي اكتمل تحميلها فعلياً"""
    valid_files = []
    for f_path in sorted(glob.glob(os.path.join(DATA_DIR, "*.h5"))):
        try:
            with h5py.File(f_path, "r"):
                valid_files.append(f_path)
        except OSError as exc:
            # تجاهل أي ملف لسه بيتحمل في الخلفية (مع طباعة السبب)
            print(f"Skipping {os.path.basename(f_path)}: {exc}")
            continue
    return valid_files


# ----------------------------------------------------------------------------
# Senders: where each batch of readings goes
# ----------------------------------------------------------------------------
class FileSender:
    """Original local mode: one JSON Lines file per batch in stream_buffer/."""

    def __init__(self):
        os.makedirs(STREAM_BUFFER_DIR, exist_ok=True)

    def send(self, chunk_df, replay_id, batch_counter, location_id, journey_id):
        # replay_id في اسم الملف عشان تشغيل الـ replay أكتر من مرة يتعالج كبيانات جديدة
        batch_filename = (
            f"batch_{replay_id}_{batch_counter:05d}_{location_id}_{journey_id}.jsonl"
        )
        chunk_df.to_json(
            os.path.join(STREAM_BUFFER_DIR, batch_filename), orient="records", lines=True
        )
        return batch_filename

    def close(self):
        pass


class KafkaSender:
    """Kafka mode: one message per reading (the same JSON line the file mode writes).

    Works with a local Kafka broker and with Azure Event Hubs (Kafka-compatible endpoint).
    The message key is the journey_id, so all readings of a journey stay in order.
    """

    def __init__(self, producer=None, topic=None):
        self.topic = topic or settings.KAFKA_TOPIC
        self.errors = []
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer(settings.kafka_producer_config())
        self.producer = producer
        try:
            # fail fast (instead of after minutes) if the broker cannot be reached
            self.producer.list_topics(timeout=15)
        except Exception as exc:
            raise RuntimeError(
                f"Cannot reach Kafka at '{settings.KAFKA_BOOTSTRAP}' ({exc}). "
                "Is the broker running? With Docker: docker compose up kafka"
            ) from exc

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.errors.append(str(err))

    def send(self, chunk_df, replay_id, batch_counter, location_id, journey_id):
        key = str(journey_id).encode("utf-8")
        lines = chunk_df.to_json(orient="records", lines=True).splitlines()
        for line in lines:
            while True:
                try:
                    self.producer.produce(
                        self.topic,
                        key=key,
                        value=line.encode("utf-8"),
                        on_delivery=self._on_delivery,
                    )
                    break
                except BufferError:
                    # local queue is full: let the client send some messages first
                    self.producer.poll(1)
            self.producer.poll(0)
        self._flush()
        return f"{len(lines)} messages -> topic '{self.topic}'"

    def _flush(self):
        remaining = self.producer.flush(60)
        if remaining:
            raise RuntimeError(f"{remaining} messages were not delivered to Kafka")
        if self.errors:
            raise RuntimeError(f"Kafka delivery failed: {self.errors[0]}")

    def close(self):
        self._flush()


def make_sender():
    if settings.SINK == "kafka":
        print(
            f"Sink: Kafka topic '{settings.KAFKA_TOPIC}' @ {settings.KAFKA_BOOTSTRAP}"
        )
        return KafkaSender()
    print(f"Sink: files in '{STREAM_BUFFER_DIR}/'")
    return FileSender()


# ----------------------------------------------------------------------------
# Replay pacing
# ----------------------------------------------------------------------------
def chunk_delay(chunk_df):
    """Seconds to wait after a batch so the replay runs at REPLAY_SPEED x real time."""
    if settings.REPLAY_SPEED <= 0 or "unixtime_seconds" not in chunk_df:
        return SLEEP_SECONDS
    ts = chunk_df["unixtime_seconds"]
    span = float(ts.iloc[-1] - ts.iloc[0])
    if not span >= 0:  # NaN or going backwards
        span = 0.0
    return min(span / settings.REPLAY_SPEED, settings.MAX_SLEEP_SECONDS)


def run_replay(test_mode=True, sender=None):
    replay_id = f"replay_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    h5_files = get_completed_h5_files()

    if not h5_files:
        print(f"No completed .h5 files found in '{DATA_DIR}'.")
        print("Download some first:  python 00_download_data.py")
        print("With Docker:          docker compose --profile download run --rm download")
        sys.exit(1)

    sender = sender or make_sender()
    speed = (
        f"{settings.REPLAY_SPEED:g}x real time"
        if settings.REPLAY_SPEED > 0
        else f"fixed {SLEEP_SECONDS}s between batches"
    )
    print(f"Starting Stream Replay | ID: {replay_id} | speed: {speed}")
    print(f"Available completed .h5 files: {len(h5_files)}")
    batch_counter = 0

    try:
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

                            # إرسال الدفعة (ملف JSONL أو رسائل Kafka)
                            batch_counter += 1
                            sent = sender.send(
                                chunk_df, replay_id, batch_counter, location_id, journey_id
                            )
                            print(
                                f"  [Batch {batch_counter}] Sent rows {start_idx} to {end_idx} -> {sent}"
                            )

                            if test_mode and batch_counter >= MAX_BATCHES_TEST:
                                print(
                                    f"\nTest mode limit reached ({MAX_BATCHES_TEST} batches). Replay stopped."
                                )
                                return batch_counter

                            time.sleep(chunk_delay(chunk_df))
    finally:
        sender.close()

    print(f"\nReplay finished: {batch_counter} batches sent.")
    return batch_counter


if __name__ == "__main__":
    # TEST_MODE=true (الافتراضي): MAX_BATCHES_TEST دفعة فقط للتأكد من سلامة البث
    # للداتا كاملة: TEST_MODE=false
    run_replay(test_mode=settings.TEST_MODE)
