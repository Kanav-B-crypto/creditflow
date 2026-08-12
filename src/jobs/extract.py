"""Read raw data out of both sources. No cleaning here - that's transform's job."""
import json

from pymongo import MongoClient
from pyspark.sql import types as T

from src.config import (
    PG_USER, PG_PASSWORD, PG_SOURCE_DB, jdbc_url,
    MONGO_URI, MONGO_DB, MONGO_COLLECTION,
)


def read_pg_table(spark, table: str, database: str = PG_SOURCE_DB):
    """Read a Postgres table over JDBC."""
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url(database))
        .option("dbtable", table)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


# Spark requires ONE type per column. Mongo gives us `device` as an object,
# a string, or nothing, and `timestamp` as epoch int / ISO string / BSON date.
# So at the boundary we coerce both to plain strings and let Spark do the
# actual parsing. Python decides "what shape is this"; Spark decides
# "what does it mean".
APP_EVENT_SCHEMA = T.StructType([
    T.StructField("event_id",             T.StringType()),
    T.StructField("customer_id",          T.StringType()),
    T.StructField("event_type",           T.StringType()),
    T.StructField("screen",               T.StringType()),
    T.StructField("session_id",           T.StringType()),
    T.StructField("event_ts_raw",         T.StringType()),
    T.StructField("device_raw",           T.StringType()),
    T.StructField("session_duration_sec", T.IntegerType()),
])


def _flatten_event(doc: dict) -> tuple:
    device = doc.get("device")
    if isinstance(device, dict):
        device_raw = json.dumps(device, default=str)   # keep as JSON text
    elif isinstance(device, str):
        device_raw = device                            # old SDK sent a bare string
    else:
        device_raw = None                              # field absent entirely

    ts = doc.get("timestamp")

    return (
        doc.get("event_id"),
        doc.get("customer_id"),
        doc.get("event_type"),
        doc.get("screen"),
        doc.get("session_id"),
        None if ts is None else str(ts),
        device_raw,
        doc.get("session_duration_sec"),
    )


def read_app_events(spark):
    """Pull app events from Mongo into a Spark DataFrame with a fixed schema."""
    client = MongoClient(MONGO_URI)
    try:
        cursor = client[MONGO_DB][MONGO_COLLECTION].find({})
        rows = [_flatten_event(d) for d in cursor]
    finally:
        client.close()

    return spark.createDataFrame(rows, schema=APP_EVENT_SCHEMA)