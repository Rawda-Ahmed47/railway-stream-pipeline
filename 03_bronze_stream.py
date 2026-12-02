import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

import settings

HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

STREAM_INPUT_DIR = settings.STREAM_BUFFER_DIR
BRONZE_DIR = os.path.join("local_output", "bronze")
CHECKPOINT_DIR = os.path.join("local_output", "checkpoints", "bronze")

event_schema = StructType(
    [
        StructField("replay_id", StringType(), True),
        StructField("location_id", StringType(), True),
        StructField("vehicle_id", StringType(), True),
        StructField("journey_id", StringType(), True),
        StructField("unixtime_seconds", DoubleType(), True),
        StructField("time_seconds", DoubleType(), True),
        StructField("left_acc_vz", DoubleType(), True),
        StructField("right_acc_vz", DoubleType(), True),
        StructField("left_acc_vx", DoubleType(), True),
        StructField("right_acc_vx", DoubleType(), True),
        StructField("left_acc_vy", DoubleType(), True),
        StructField("right_acc_vy", DoubleType(), True),
        StructField("speed", DoubleType(), True),
        StructField("distance", DoubleType(), True),
    ]
)


def parse_kafka_value(kafka_df):
    """Kafka message value (one JSON line per reading) -> the 14 raw columns.

    A corrupt message becomes an all-null row, exactly like a corrupt line in the
    file mode, and is later sent to Quarantine by the Silver step.
    """
    return kafka_df.select(
        F.from_json(F.col("value").cast("string"), event_schema).alias("e")
    ).select("e.*")


def build_raw_stream(spark):
    """Raw readings as a stream: from Kafka (SINK=kafka) or from JSONL files."""
    if settings.SINK == "kafka":
        print(
            f"Source: Kafka topic '{settings.KAFKA_TOPIC}' @ {settings.KAFKA_BOOTSTRAP}"
        )
        kafka_df = (
            spark.readStream.format("kafka").options(**settings.spark_kafka_options()).load()
        )
        return parse_kafka_value(kafka_df)

    print(f"Source: JSONL files in '{STREAM_INPUT_DIR}/'")
    return (
        spark.readStream.schema(event_schema)
        .option("maxFilesPerTrigger", 50)
        .json(STREAM_INPUT_DIR)
    )


def run_bronze_stream():
    builder = (
        SparkSession.builder.appName("03_BronzeRawIngestion")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if settings.SINK == "kafka" and not os.getenv("DATABRICKS_RUNTIME_VERSION"):
        # Spark downloads the Kafka connector (Databricks already includes it)
        builder = builder.config("spark.jars.packages", settings.spark_kafka_package())
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    raw_stream = build_raw_stream(spark).withColumn(
        "ingestion_time", F.current_timestamp()
    )

    query = (
        raw_stream.writeStream.format("parquet")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("path", BRONZE_DIR)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .queryName("BronzeStream")
        .start()
    )

    print("Processing BRONZE raw ingestion...")
    query.awaitTermination()
    spark.stop()
    print("Bronze stream completed cleanly!")


if __name__ == "__main__":
    run_bronze_stream()