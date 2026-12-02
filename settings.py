"""Central settings for the pipeline.

Every value can be overridden with an environment variable, so the same code runs
  * locally (defaults),
  * inside Docker Compose (see docker-compose.yml), and
  * later against Azure Event Hubs (Kafka-compatible endpoint) by changing only the
    KAFKA_* variables.
"""

import os


def _bool(name: str, default: bool) -> bool:
    return os.getenv(name, str(default)).strip().lower() in ("1", "true", "yes", "y")


# ---------------------------------------------------------------- paths
DATA_DIR = os.getenv("DATA_DIR", os.path.join("..", "onboardeu_dataset"))
STREAM_BUFFER_DIR = os.getenv("STREAM_BUFFER_DIR", "stream_buffer")

# ------------------------------------------------- where replayed events go
# "file"  -> JSONL files in stream_buffer/ (original local mode)
# "kafka" -> messages on a Kafka topic (local Kafka via Docker, or Azure Event Hubs)
SINK = os.getenv("SINK", "file").strip().lower()

# ---------------------------------------------------------------- replay
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "1000"))  # rows per batch
# REPLAY_SPEED: 1 = real time, 10 = 10x faster, 100 = 100x faster.
# The pause between batches is (time span of the batch in the data) / REPLAY_SPEED.
# 0 = ignore the data timestamps and sleep SLEEP_SECONDS between batches.
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "100"))
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", "0.5"))
MAX_SLEEP_SECONDS = float(os.getenv("MAX_SLEEP_SECONDS", "2"))  # cap for gaps in the data
TEST_MODE = _bool("TEST_MODE", True)  # True = only MAX_BATCHES_TEST batches
MAX_BATCHES_TEST = int(os.getenv("MAX_BATCHES_TEST", "35"))
# 00_download_data.py: 0 = download every .h5 file, N = only the N smallest
MAX_H5_FILES = int(os.getenv("MAX_H5_FILES", "0"))

# ----------------------------------------------------------------- Kafka
# Local Docker Compose: containers use kafka:9092, programs on the host use localhost:9094.
# Azure Event Hubs: <namespace>.servicebus.windows.net:9093 + SASL_SSL (see README).
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-events")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper()
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")
KAFKA_SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "$ConnectionString")
KAFKA_SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "")
KAFKA_MAX_OFFSETS_PER_TRIGGER = int(os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "50000"))


def kafka_producer_config() -> dict:
    """Settings for confluent_kafka.Producer."""
    cfg = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "hdf5-replay",
        "linger.ms": 20,
    }
    if KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        cfg.update(
            {
                "security.protocol": KAFKA_SECURITY_PROTOCOL,
                "sasl.mechanisms": KAFKA_SASL_MECHANISM,
                "sasl.username": KAFKA_SASL_USERNAME,
                "sasl.password": KAFKA_SASL_PASSWORD,
            }
        )
    return cfg


def spark_kafka_options() -> dict:
    """Options for spark.readStream.format("kafka")."""
    opts = {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
        "subscribe": KAFKA_TOPIC,
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": str(KAFKA_MAX_OFFSETS_PER_TRIGGER),
        "failOnDataLoss": "false",
    }
    if KAFKA_SECURITY_PROTOCOL != "PLAINTEXT":
        # Databricks ships a shaded Kafka client, so the login module has another package name.
        shaded = "kafkashaded." if os.getenv("DATABRICKS_RUNTIME_VERSION") else ""
        login = f"{shaded}org.apache.kafka.common.security.plain.PlainLoginModule"
        opts.update(
            {
                "kafka.security.protocol": KAFKA_SECURITY_PROTOCOL,
                "kafka.sasl.mechanism": KAFKA_SASL_MECHANISM,
                "kafka.sasl.jaas.config": (
                    f'{login} required username="{KAFKA_SASL_USERNAME}" '
                    f'password="{KAFKA_SASL_PASSWORD}";'
                ),
            }
        )
    return opts


def spark_kafka_package() -> str:
    """Maven coordinates of the Spark-Kafka connector matching the installed PySpark."""
    override = os.getenv("SPARK_KAFKA_PACKAGE")
    if override:
        return override
    import pyspark

    version = pyspark.__version__
    scala = "2.13" if int(version.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"
