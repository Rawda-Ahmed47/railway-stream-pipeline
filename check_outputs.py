import os
from pyspark.sql import SparkSession

# إعداد مسار Hadoop داخل الجلسة
HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

spark = (
    SparkSession.builder.appName("CheckPipelineOutputs")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

layers = ["bronze", "silver", "quarantine", "gold"]

for layer in layers:
    path = os.path.join("local_output", layer)
    print("=" * 60)
    print(f"LAYER: {layer.upper()}")
    try:
        df = spark.read.parquet(path)
        count = df.count()
        print(f"Total Rows: {count:,}")
        if count > 0:
            df.show(5, truncate=False)
    except Exception:
        print("No parquet data written yet in this layer.")

spark.stop()