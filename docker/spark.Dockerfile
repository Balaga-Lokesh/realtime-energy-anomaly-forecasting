# Spark Structured Streaming job and the replay producer (same image, different commands).
FROM python:3.12-slim

# Spark needs a JVM (Java 17 or 21); procps provides `ps`, which Spark's launch scripts call.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Resolve the Spark-Kafka connector once at build time, so containers start without downloading it.
RUN python -c "import pyspark; from pyspark.sql import SparkSession; \
s = SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.13:' + pyspark.__version__).getOrCreate(); s.stop()"

COPY src/ src/
COPY tests/ tests/

ENV PYTHONUNBUFFERED=1
