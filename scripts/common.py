"""Utilitaires communs : SparkSession connectee au cluster + MinIO (S3A) + schemas."""
import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

LAKE = "s3a://lake"
HISTORY_PATH = f"{LAKE}/bronze/history/orders_history.jsonl"
RESTAURANTS_PATH = f"{LAKE}/reference/restaurants.json"
RESULTS_DIR = "/workspace/results"

# --- Paquets (versions alignees sur Spark 3.5.3 / Scala 2.12) ---
S3_PKGS = ["org.apache.hadoop:hadoop-aws:3.3.4", "com.amazonaws:aws-java-sdk-bundle:1.12.262"]
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
DELTA_PKG = "io.delta:delta-spark_2.12:3.2.0"
GRAPHFRAMES_PKG = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

RESTAURANTS_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def get_spark(app_name="BigData2", packages=(), delta=False, cores_max=None,
              shuffle_partitions=8, extra_conf=None):
    """SparkSession reliee au Master. `packages` s'ajoute aux paquets S3A.
    cores_max limite les coeurs pris par l'application (laisse de la place aux autres)."""
    pkgs = S3_PKGS + list(packages) + ([DELTA_PKG] if delta and DELTA_PKG not in packages else [])
    b = (
        SparkSession.builder.appName(app_name)
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.jars.packages", ",".join(pkgs))
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    )
    cm = cores_max or os.getenv("CORES_MAX")
    if cm:
        b = b.config("spark.cores.max", str(cm))
    if delta:
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog",
                      "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    for k, v in (extra_conf or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_restaurants(spark, path=RESTAURANTS_PATH):
    """restaurants.json : tableau JSON ou JSON Lines, detecte automatiquement."""
    first = spark.read.text(path).first()[0].strip()
    return (spark.read.schema(RESTAURANTS_SCHEMA)
            .option("multiLine", first.startswith("[")).json(path))


def record_timing(name, seconds):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = f"{RESULTS_DIR}/timings.json"
    data = {}
    if os.path.exists(path):
        with open(path) as f:
            data = json.load(f)
    data[name] = round(seconds, 3)
    with open(path, "w") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)


def keep_ui_open():
    seconds = int(os.getenv("KEEP_UI", "0"))
    if seconds:
        print(f"\n>> Spark UI disponible sur http://localhost:4040 pendant {seconds}s")
        time.sleep(seconds)
