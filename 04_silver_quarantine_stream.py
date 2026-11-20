import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

BRONZE_DIR = os.path.join("local_output", "bronze")
SILVER_DIR = os.path.join("local_output", "silver")
QUARANTINE_DIR = os.path.join("local_output", "quarantine")
CHECKPOINT_BASE = os.path.join("local_output", "checkpoints")

bronze_schema = StructType(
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
        StructField("ingestion_time", TimestampType(), True),
    ]
)


def run_silver_quarantine_stream():
    spark = (
        SparkSession.builder.appName("04_SilverValidationStream")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    bronze_stream = (
        spark.readStream.schema(bronze_schema)
        .option("maxFilesPerTrigger", 5)
        .parquet(BRONZE_DIR)
    )

    validated_stream = bronze_stream.withColumn(
        "rejection_reason",
        F.when(
            F.col("location_id").isNull()
            | F.col("vehicle_id").isNull()
            | F.col("journey_id").isNull()
            | F.col("unixtime_seconds").isNull(),
            F.lit("MISSING_REQUIRED_METADATA"),
        )
        .when(
            F.col("left_acc_vz").isNull()
            | F.isnan(F.col("left_acc_vz"))
            | F.col("right_acc_vz").isNull()
            | F.isnan(F.col("right_acc_vz")),
            F.lit("INVALID_OR_NAN_ACCELERATION"),
        )
        .when(
            F.col("speed").isNull()
            | F.isnan(F.col("speed"))
            | (F.col("speed") < 0.0)
            | (F.col("speed") > 100.0),
            F.lit("OUT_OF_RANGE_SPEED"),
        )
        .otherwise(F.lit(None)),
    )

    quarantine_query = (
        validated_stream.filter(F.col("rejection_reason").isNotNull())
        .writeStream.format("parquet")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("path", QUARANTINE_DIR)
        .option("checkpointLocation", os.path.join(CHECKPOINT_BASE, "quarantine"))
        .queryName("QuarantineStream")
        .start()
    )

    silver_query = (
        validated_stream.filter(F.col("rejection_reason").isNull())
        .drop("rejection_reason")
        .withColumn(
            "event_time",
            F.to_timestamp(F.from_unixtime(F.col("unixtime_seconds"))),
        )
        .writeStream.format("parquet")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("path", SILVER_DIR)
        .option("checkpointLocation", os.path.join(CHECKPOINT_BASE, "silver"))
        .queryName("SilverStream")
        .start()
    )

    print("Processing SILVER & QUARANTINE...")
    quarantine_query.awaitTermination()
    silver_query.awaitTermination()
    spark.stop()
    print("Silver & Quarantine completed cleanly!")


if __name__ == "__main__":
    run_silver_quarantine_stream()