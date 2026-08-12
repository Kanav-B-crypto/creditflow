"""One place to build the SparkSession, so host and container agree."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOCAL_JAR = PROJECT_ROOT / "jars" / "postgresql-42.7.3.jar"


def get_spark(app_name: str = "creditflow"):
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")   # 200 is absurd for 20k rows
        .config("spark.driver.memory", "2g")
    )

    # On the host we point Spark at the jar we downloaded.
    # Inside the Airflow image the driver already sits in pyspark/jars,
    # so this path won't exist there and we skip it.
    if LOCAL_JAR.exists():
        builder = builder.config("spark.jars", str(LOCAL_JAR))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark