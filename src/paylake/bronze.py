"""Bronze: land files exactly as delivered, incrementally and exactly once.

Structured Streaming with `trigger(availableNow=True)` processes every file not yet recorded in the checkpoint, then
stops — a batch job with streaming bookkeeping. On Databricks the source becomes Auto Loader (`cloudFiles`);
locally it is Spark's open-source file source. Either way, re-running ingests nothing twice.

Bronze stores everything as strings (CSV) or as the raw line (JSON), so a bad record can never fail ingestion;
parsing and validation happen in silver, where failures are quarantined with a reason.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from paylake.config import Settings
from paylake.generate import ACCOUNT_COLS, CUSTOMER_COLS, HOLDER_COLS, MERCHANT_COLS

CSV_SOURCES = {
    "customers": CUSTOMER_COLS,
    "accounts": ACCOUNT_COLS,
    "account_holders": HOLDER_COLS,
    "merchants": MERCHANT_COLS,
}
JSON_SOURCES = ("payment_events",)
SOURCES = (*CSV_SOURCES, *JSON_SOURCES)


def _reader(spark: SparkSession, s: Settings, fmt: str):
    if s.use_autoloader:
        return spark.readStream.format("cloudFiles").option("cloudFiles.format", fmt)
    return spark.readStream.format(fmt)


def _source_stream(spark: SparkSession, s: Settings, entity: str) -> DataFrame:
    path = f"{s.landing}/{entity}"
    if entity in CSV_SOURCES:
        schema = StructType([StructField(c, StringType()) for c in CSV_SOURCES[entity]])
        df = _reader(spark, s, "csv").option("header", "true").schema(schema).load(path)
    else:
        df = _reader(spark, s, "text").load(path)  # one raw JSON line per row, column `value`
    # Partition directories (batch_date=...) would otherwise be inferred; take the date from the path instead.
    df = df.drop("batch_date") if "batch_date" in df.columns else df
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_date", F.to_date(F.regexp_extract("_source_file", r"batch_date=(\d{4}-\d{2}-\d{2})", 1)))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest(spark: SparkSession, s: Settings, entity: str) -> int:
    """Ingest new files for one source; returns the number of rows appended."""
    table = s.t("bronze", entity)
    before = spark.table(table).count() if spark.catalog.tableExists(table) else 0
    query = (
        _source_stream(spark, s, entity)
        .writeStream.format("delta")
        .option("checkpointLocation", f"{s.checkpoints}/bronze_{entity}")
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()
    return spark.table(table).count() - before


def ingest_all(spark: SparkSession, s: Settings) -> dict[str, int]:
    return {entity: ingest(spark, s, entity) for entity in SOURCES}
