import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

SILVER_DIR = os.path.join("local_output", "silver")
GOLD_DIR = os.path.join("local_output", "gold")
CHECKPOINT_DIR = os.path.join("local_output", "checkpoints", "gold")

silver_schema = StructType(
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
        StructField("event_time", TimestampType(), True),
    ]
)


def run_gold_kpi_stream():
    spark = (
        SparkSession.builder.appName("05_GoldAnomalyKPIStream")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    silver_stream = (
        spark.readStream.schema(silver_schema)
        .option("maxFilesPerTrigger", 1)
        .parquet(SILVER_DIR)
    )

    gold_stream = (
        silver_stream.withWatermark("event_time", "2 seconds")
        .groupBy(
            F.window(F.col("event_time"), "1 second"),
            F.col("replay_id"),
            F.col("location_id"),
            F.col("vehicle_id"),
            F.col("journey_id"),
        )
        .agg(
            F.count("*").alias("sample_count"),
            F.round(F.avg("speed"), 3).alias("avg_speed_ms"),
            F.round(F.min("distance"), 3).alias("start_distance_m"),
            F.round(F.max("distance"), 3).alias("end_distance_m"),
            F.round(F.sqrt(F.avg(F.pow(F.col("left_acc_vz"), 2))), 3).alias("left_vz_rms"),
            F.round(F.sqrt(F.avg(F.pow(F.col("right_acc_vz"), 2))), 3).alias("right_vz_rms"),
            F.round(F.max(F.abs(F.col("left_acc_vz"))), 3).alias("left_vz_peak"),
            F.round(F.max(F.abs(F.col("right_acc_vz"))), 3).alias("right_vz_peak"),
            F.round(F.stddev("left_acc_vz"), 3).alias("left_vz_std"),
            F.round(F.stddev("right_acc_vz"), 3).alias("right_vz_std"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
        .withColumn(
            "peak_zscore",
            F.round(
                (
                    F.greatest(F.col("left_vz_peak"), F.col("right_vz_peak"))
                    - F.greatest(F.col("left_vz_rms"), F.col("right_vz_rms"))
                )
                / (
                    F.coalesce(F.greatest(F.col("left_vz_std"), F.col("right_vz_std")), F.lit(1.0))
                    + F.lit(0.001)
                ),
                3,
            ),
        )
        .withColumn(
            "is_anomaly_candidate",
            (F.col("left_vz_rms") > 25.0)
            | (F.col("right_vz_rms") > 25.0)
            | (F.col("peak_zscore") > 3.5),
        )
    )

    query = (
        gold_stream.writeStream.format("parquet")
        .outputMode("append")
        .trigger(availableNow=True)
        .option("path", GOLD_DIR)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .queryName("GoldKPIStream")
        .start()
    )

    print("Processing GOLD KPIs & Anomaly Detection...")
    query.awaitTermination()
    spark.stop()
    print("Gold KPI stream completed cleanly!")


if __name__ == "__main__":
    run_gold_kpi_stream()