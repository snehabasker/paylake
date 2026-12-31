"""Silver: typed, cleaned, de-duplicated records per delivery batch — plus a quarantine for what fails validation.

Per entity, silver keeps a *change log* (`silver.<entity>`, one row per business key and change timestamp, partitioned
by `_batch_date`). It is written with `replaceWhere` on the batch date, so re-running a day replaces exactly that
day: idempotent by construction.

`silver.payments` is different: current state per payment, maintained with a Delta MERGE from the event log. The merge
is order-independent (timestamps are coalesced, status is derived from them), so late and re-delivered events
converge to the same row whatever order they arrive in.
"""

from __future__ import annotations

from collections.abc import Sequence

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from paylake.config import Settings
from paylake.spark import cached, release

EVENT_FIELDS = ["event_id", "payment_id", "account_id", "merchant_id", "event_type", "amount", "currency",
                "channel", "event_ts"]
EVENT_SCHEMA = StructType([StructField(c, StringType()) for c in EVENT_FIELDS])
EVENT_TYPES = ("authorized", "settled", "reversed")
SEGMENTS = ("retail", "premium", "business")
ACCOUNT_STATUSES = ("active", "blocked", "closed")


# --- helpers ------------------------------------------------------------------------------------------------
def _try_ts(c: Column) -> Column:
    """Lenient ISO-8601 parse (Z, +01:00, or no zone = UTC). NULL instead of an error, also under ANSI mode."""
    return F.try_to_timestamp(c)


def _try_decimal(col_sql: str) -> Column:
    """Dutch decimal comma ("12,50") -> 12.50; try_cast yields NULL for garbage instead of failing the job."""
    return F.expr(f"try_cast(regexp_replace({col_sql}, ',', '.') AS decimal(18,2))")


def _first_failure(rules: Sequence[tuple[str, Column]]) -> Column:
    """Name of the first rule whose condition is true, else NULL (= valid)."""
    return F.coalesce(*[F.when(cond, F.lit(reason)) for reason, cond in rules])


def _write_batch(spark: SparkSession, df: DataFrame, table: str, batch_date: str) -> None:
    """Replace exactly one batch partition (idempotent re-runs)."""
    writer = df.write.format("delta").mode("overwrite")
    if spark.catalog.tableExists(table):
        writer.option("replaceWhere", f"_batch_date = DATE'{batch_date}'").saveAsTable(table)
    else:
        writer.partitionBy("_batch_date").saveAsTable(table)


def _quarantine(spark: SparkSession, s: Settings, entity: str, bad: DataFrame, payload: Column,
                batch_date: str) -> None:
    """Failed rows are kept with their reason and original payload — never silently dropped."""
    table = s.t("silver", "quarantine")
    out = bad.select(
        F.lit(entity).alias("entity"),
        F.col("_reason").alias("reason"),
        payload.alias("payload"),
        "_source_file",
        F.col("_batch_date"),
        F.current_timestamp().alias("_quarantined_at"),
    )
    if spark.catalog.tableExists(table):
        (out.write.format("delta").mode("overwrite")
         .option("replaceWhere", f"_batch_date = DATE'{batch_date}' AND entity = '{entity}'").saveAsTable(table))
    else:
        out.write.format("delta").partitionBy("_batch_date").saveAsTable(table)


def _bronze_batch(spark: SparkSession, s: Settings, entity: str, batch_date: str) -> DataFrame:
    return spark.table(s.t("bronze", entity)).where(F.col("_batch_date") == F.lit(batch_date).cast("date"))


def _split(df: DataFrame, rules: Sequence[tuple[str, Column]]) -> tuple[DataFrame, DataFrame]:
    df = df.withColumn("_reason", _first_failure(rules))
    return df.where(F.col("_reason").isNull()).drop("_reason"), df.where(F.col("_reason").isNotNull())


def _dedup(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep one row per key — the first ingested (exact re-deliveries)."""
    w = Window.partitionBy(*keys).orderBy("_ingested_at", "_source_file")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --- master data --------------------------------------------------------------------------------------------
def _clean_customers(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    raw_cols = [c for c in df.columns if not c.startswith("_")]
    typed = df.select(
        F.upper(F.trim("customer_id")).alias("customer_id"),
        F.trim("full_name").alias("full_name"),
        F.lower(F.trim("email")).alias("email"),
        F.try_to_timestamp(F.col("date_of_birth"), F.lit("yyyy-MM-dd")).cast("date").alias("date_of_birth"),
        F.initcap(F.trim("city")).alias("city"),
        F.lower(F.trim("segment")).alias("segment"),
        _try_ts(F.col("updated_at")).alias("updated_at"),
        F.struct(*[F.col(c) for c in raw_cols]).alias("_raw"),
        "_source_file", "_batch_date", "_ingested_at",
    )
    good, bad = _split(typed, [
        ("missing_customer_id", F.coalesce(F.col("customer_id"), F.lit("")) == ""),
        ("bad_updated_at", F.col("updated_at").isNull()),
        ("invalid_segment", ~F.col("segment").isin(*SEGMENTS)),
    ])
    return _dedup(good, ["customer_id", "updated_at"]).drop("_raw"), bad


def _clean_accounts(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    raw_cols = [c for c in df.columns if not c.startswith("_")]
    typed = df.select(
        F.upper(F.trim("account_id")).alias("account_id"),
        F.upper(F.regexp_replace("iban", r"\s", "")).alias("iban"),
        F.lower(F.trim("product")).alias("product"),
        F.upper(F.trim("currency")).alias("currency"),
        F.lower(F.trim("status")).alias("status"),
        F.try_to_timestamp(F.col("opened_date"), F.lit("yyyy-MM-dd")).cast("date").alias("opened_date"),
        _try_ts(F.col("updated_at")).alias("updated_at"),
        F.struct(*[F.col(c) for c in raw_cols]).alias("_raw"),
        "_source_file", "_batch_date", "_ingested_at",
    )
    good, bad = _split(typed, [
        ("missing_account_id", F.coalesce(F.col("account_id"), F.lit("")) == ""),
        ("bad_updated_at", F.col("updated_at").isNull()),
        ("invalid_status", ~F.col("status").isin(*ACCOUNT_STATUSES)),
    ])
    return _dedup(good, ["account_id", "updated_at"]).drop("_raw"), bad


def _clean_holders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    raw_cols = [c for c in df.columns if not c.startswith("_")]
    typed = df.select(
        F.upper(F.trim("account_id")).alias("account_id"),
        F.upper(F.trim("customer_id")).alias("customer_id"),
        F.lower(F.trim("role")).alias("role"),
        _try_ts(F.col("updated_at")).alias("updated_at"),
        F.struct(*[F.col(c) for c in raw_cols]).alias("_raw"),
        "_source_file", "_batch_date", "_ingested_at",
    )
    good, bad = _split(typed, [
        ("missing_key", (F.coalesce(F.col("account_id"), F.lit("")) == "")
         | (F.coalesce(F.col("customer_id"), F.lit("")) == "")),
        ("bad_updated_at", F.col("updated_at").isNull()),
        ("invalid_role", ~F.col("role").isin("primary", "joint")),
    ])
    return _dedup(good, ["account_id", "customer_id", "updated_at"]).drop("_raw"), bad


def _clean_merchants(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    raw_cols = [c for c in df.columns if not c.startswith("_")]
    typed = df.select(
        F.upper(F.trim("merchant_id")).alias("merchant_id"),
        F.trim("name").alias("name"),
        F.trim("mcc").alias("mcc"),
        F.initcap(F.trim("city")).alias("city"),
        F.upper(F.trim("country")).alias("country"),
        _try_ts(F.col("updated_at")).alias("updated_at"),
        F.struct(*[F.col(c) for c in raw_cols]).alias("_raw"),
        "_source_file", "_batch_date", "_ingested_at",
    )
    good, bad = _split(typed, [
        ("missing_merchant_id", F.coalesce(F.col("merchant_id"), F.lit("")) == ""),
        ("bad_updated_at", F.col("updated_at").isNull()),
        ("invalid_mcc", ~F.col("mcc").rlike(r"^\d{4}$")),
    ])
    return _dedup(good, ["merchant_id", "updated_at"]).drop("_raw"), bad


MASTER = {
    "customers": _clean_customers,
    "accounts": _clean_accounts,
    "account_holders": _clean_holders,
    "merchants": _clean_merchants,
}


def build_master(spark: SparkSession, s: Settings, entity: str, batch_date: str) -> dict[str, int]:
    good, bad = MASTER[entity](_bronze_batch(spark, s, entity, batch_date))
    good = cached(good)
    _write_batch(spark, good, s.t("silver", entity), batch_date)
    _quarantine(spark, s, entity, bad, F.to_json("_raw"), batch_date)
    stats = {"valid": good.count(), "quarantined": bad.count()}
    release(good)
    return stats


# --- payment events -----------------------------------------------------------------------------------------
def clean_payment_events(df: DataFrame, batch_date: str) -> tuple[DataFrame, DataFrame]:
    """Parse raw JSON lines; return (valid, quarantined). Pure function of the bronze batch -> unit-testable."""
    p = df.withColumn("j", F.from_json("value", EVENT_SCHEMA))
    typed = p.select(
        F.col("j.event_id").alias("event_id"),
        F.upper(F.trim("j.payment_id")).alias("payment_id"),
        F.upper(F.trim("j.account_id")).alias("account_id"),
        F.upper(F.trim("j.merchant_id")).alias("merchant_id"),
        F.lower(F.trim("j.event_type")).alias("event_type"),
        _try_decimal("j.amount").alias("amount"),
        F.upper(F.trim("j.currency")).alias("currency"),
        F.lower(F.trim("j.channel")).alias("channel"),
        _try_ts(F.col("j.event_ts")).alias("event_ts"),
        F.col("value").alias("raw"),
        "_source_file", "_batch_date", "_ingested_at",
    )
    horizon = F.lit(batch_date).cast("date") + F.expr("INTERVAL 2 DAYS")
    good, bad = _split(typed, [
        ("malformed_json", F.col("event_id").isNull()),
        ("missing_account_id", F.coalesce(F.col("account_id"), F.lit("")) == ""),
        ("bad_amount", F.col("amount").isNull() | (F.col("amount") <= 0)),
        ("bad_timestamp", F.col("event_ts").isNull()),
        ("future_timestamp", F.col("event_ts") > horizon.cast("timestamp")),
        ("invalid_event_type", ~F.col("event_type").isin(*EVENT_TYPES)),
    ])
    return _dedup(good, ["event_id"]).drop("raw"), bad


def build_payment_events(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, int]:
    table = s.t("silver", "payment_events")
    good, bad = clean_payment_events(_bronze_batch(spark, s, "payment_events", batch_date), batch_date)
    if spark.catalog.tableExists(table):  # drop events already accepted in an *earlier* batch (re-sent)
        seen = spark.table(table).where(F.col("_batch_date") < F.lit(batch_date).cast("date")).select("event_id")
        good = good.join(seen, "event_id", "left_anti")
    good = cached(good)
    _write_batch(spark, good, table, batch_date)
    _quarantine(spark, s, "payment_events", bad, F.col("raw"), batch_date)
    stats = {"valid": good.count(), "quarantined": bad.count()}
    release(good)
    merge_payments(spark, s, batch_date)
    return stats


def merge_payments(spark: SparkSession, s: Settings, batch_date: str) -> None:
    """Upsert current payment state from this batch's events (order-independent, idempotent)."""
    ev = spark.table(s.t("silver", "payment_events")).where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    first = Window.partitionBy("payment_id").orderBy("event_ts", "event_id")
    src = (
        ev.withColumn("_rn", F.row_number().over(first))
        .groupBy("payment_id")
        .agg(
            F.first(F.when(F.col("_rn") == 1, F.col("account_id")), ignorenulls=True).alias("account_id"),
            F.first(F.when(F.col("_rn") == 1, F.col("merchant_id")), ignorenulls=True).alias("merchant_id"),
            F.first(F.when(F.col("_rn") == 1, F.col("amount")), ignorenulls=True).alias("amount"),
            F.first(F.when(F.col("_rn") == 1, F.col("currency")), ignorenulls=True).alias("currency"),
            F.first(F.when(F.col("_rn") == 1, F.col("channel")), ignorenulls=True).alias("channel"),
            F.min(F.when(F.col("event_type") == "authorized", F.col("event_ts"))).alias("authorized_ts"),
            F.min(F.when(F.col("event_type") == "settled", F.col("event_ts"))).alias("settled_ts"),
            F.min(F.when(F.col("event_type") == "reversed", F.col("event_ts"))).alias("reversed_ts"),
        )
    )
    status = ("CASE WHEN {r} IS NOT NULL THEN 'reversed' WHEN {s} IS NOT NULL THEN 'settled' "
              "ELSE 'authorized' END")
    table = s.t("silver", "payments")
    if not spark.catalog.tableExists(table):
        (src.withColumn("status", F.expr(status.format(r="reversed_ts", s="settled_ts")))
         .withColumn("_updated_at", F.current_timestamp())
         .write.format("delta").saveAsTable(table))
        return
    coalesce = {c: f"coalesce(t.{c}, s.{c})" for c in ["authorized_ts", "settled_ts", "reversed_ts"]}
    (
        DeltaTable.forName(spark, table).alias("t")
        .merge(src.alias("s"), "t.payment_id = s.payment_id")
        .whenMatchedUpdate(
            # only touch the row if this batch tells us something new -> re-runs write nothing
            condition=" OR ".join(f"(t.{c} IS NULL AND s.{c} IS NOT NULL)" for c in coalesce),
            set={**coalesce,
                 "status": status.format(r=coalesce["reversed_ts"], s=coalesce["settled_ts"]),
                 "_updated_at": "current_timestamp()"},
        )
        .whenNotMatchedInsert(values={
            **{c: f"s.{c}" for c in ["payment_id", "account_id", "merchant_id", "amount", "currency", "channel",
                                     "authorized_ts", "settled_ts", "reversed_ts"]},
            "status": status.format(r="s.reversed_ts", s="s.settled_ts"),
            "_updated_at": "current_timestamp()",
        })
        .execute()
    )


def build_all(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, dict[str, int]]:
    out = {entity: build_master(spark, s, entity, batch_date) for entity in MASTER}
    out["payment_events"] = build_payment_events(spark, s, batch_date)
    return out
