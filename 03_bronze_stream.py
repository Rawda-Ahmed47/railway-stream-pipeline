import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

STREAM_INPUT_DIR = "stream_buffer"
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


def run_bronze_stream():
    spark = (
        SparkSession.builder.appName("03_BronzeRawIngestion")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw_stream = (
        spark.readStream.schema(event_schema)
        .option("maxFilesPerTrigger", 50)
        .json(STREAM_INPUT_DIR)
        .withColumn("ingestion_time", F.current_timestamp())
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