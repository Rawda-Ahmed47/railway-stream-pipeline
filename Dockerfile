# bookworm (Debian 12) is pinned on purpose: newer Debian releases no longer ship OpenJDK 17
FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HDF5_USE_FILE_LOCKING=FALSE

# Java is required by PySpark
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps ca-certificates \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --default-timeout=1000 --retries=10 -r requirements.txt "pyspark==3.5.3" "pandas<3" "numpy<2"

# Download the Spark<->Kafka connector once, at build time (it is cached in ~/.ivy2),
# so running the pipeline does not need to reach Maven again.
COPY settings.py .
RUN python -c "from pyspark.sql import SparkSession; import settings; s = SparkSession.builder.master('local[1]').config('spark.jars.packages', settings.spark_kafka_package()).getOrCreate(); s.stop()" \
 || echo "WARNING: could not pre-fetch the Kafka connector; it will be downloaded on the first run"

COPY *.py ./

CMD ["python", "02_hdf5_replay.py"]
