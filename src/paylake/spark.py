"""Spark session: reuse Databricks' session there, build a Delta-enabled local one elsewhere."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession

from paylake.config import LAYERS, Settings, data_root, is_databricks


def get_spark(app: str = "paylake") -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    if is_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    root = data_root()
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[4]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", f"{root}/warehouse")
        # Embedded Derby metastore: single JVM at a time (Airflow uses a 1-slot pool locally; UC on Databricks).
        .config("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={root}/metastore_db;create=true")
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={root}")
        # Delta owns the schema; stop Hive's metastore from vetoing (and logging) Delta overwrites.
        .config("spark.hadoop.hive.metastore.disallow.incompatible.col.type.changes", "false")
        .config("spark.sql.shuffle.partitions", os.environ.get("PAYLAKE_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.environ.get("PAYLAKE_DRIVER_MEMORY", "2g"))
        .enableHiveSupport()
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_schemas(spark: SparkSession, s: Settings) -> None:
    for layer in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s.schema(layer)}")


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(name)


def cached(df: DataFrame) -> DataFrame:
    """Cache locally. A no-op on Databricks: serverless compute rejects DataFrame caching, and callers only cache
    to avoid recomputation, never for correctness."""
    return df if is_databricks() else df.cache()


def release(df: DataFrame) -> None:
    if not is_databricks():
        df.unpersist()
