import os
import requests
from pyspark.sql import SparkSession

# 1. تجهيز فولدر hadoop/bin وتحميل ملفات تشغيل Spark على ويندوز
HADOOP_DIR = os.path.abspath("hadoop")
BIN_DIR = os.path.join(HADOOP_DIR, "bin")
os.makedirs(BIN_DIR, exist_ok=True)

BASE_URL = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin"
FILES = ["winutils.exe", "hadoop.dll"]

for fname in FILES:
    fpath = os.path.join(BIN_DIR, fname)
    if not os.path.exists(fpath):
        print(f"Downloading {fname}...")
        r = requests.get(f"{BASE_URL}/{fname}", timeout=30)
        r.raise_for_status()
        with open(fpath, "wb") as f:
            f.write(r.content)

# 2. تعريف مسار Hadoop للـ Spark داخل الجلسة الحالية
os.environ["HADOOP_HOME"] = HADOOP_DIR
os.environ["PATH"] = BIN_DIR + os.pathsep + os.environ.get("PATH", "")

# 3. تشغيل SparkSession واختبار الكتابة على الهارد
print("Starting SparkSession test...")
spark = (
    SparkSession.builder.appName("RailwaySparkSetupTest")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# تجربة إنشاء جدول صغير وحفظه بصيغة Parquet
test_data = [("X1698_175050", "vehicle#4", 54.62), ("X1666_175050", "vehicle09", 10.39)]
df = spark.createDataFrame(test_data, ["location_id", "vehicle_id", "left_acc_vz"])

test_out = os.path.join("local_output", "spark_test")
df.write.mode("overwrite").parquet(test_out)

print("Spark Read-Back Test:")
spark.read.parquet(test_out).show()
print("SUCCESS: PySpark is fully configured and ready on Windows!")

spark.stop()