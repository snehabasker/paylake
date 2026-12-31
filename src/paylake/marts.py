"""Gold: Kimball star schema derived from the raw vault (information marts).

  dim_customer   SCD type 2 — one row per version of (city, segment); valid_from/valid_to/is_current.
                 No direct PII: age band is derived, name/email stay in the vault's PII satellite.
  dim_account    type 1 (current state) + current primary holder
  dim_merchant   type 1; merchants seen only in payments (no master data yet) get 'Unknown' attributes
  dim_date       calendar for the data range
  fct_payments   grain: one row per payment, current status. The customer key is resolved *as of the
                 authorisation time* (point-in-time join), so history isn't rewritten when a customer moves.

Gold is fully re-derived from the vault each run (`CREATE OR REPLACE`): the vault is the system of record, so marts are
disposable and can be redesigned without reloading sources.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from paylake.config import Settings
from paylake.generate import MCC
from paylake.spark import cached, release

HIGH_DATE = "9999-12-31 00:00:00"
# Fixed reference rates for the demo (EUR per unit). A real platform would join a daily FX rate table.
FX_TO_EUR = {"EUR": 1.0, "USD": 0.92, "GBP": 1.17, "CHF": 1.05}


def _v(spark: SparkSession, s: Settings, name: str) -> DataFrame:
    return spark.table(s.t("vault", name))


def _latest(df: DataFrame, key: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col("effective_ts").desc(), F.col("load_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _overwrite(df: DataFrame, table: str, partition_by: str | None = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(partition_by)
    w.saveAsTable(table)


def dim_customer(spark: SparkSession, s: Settings) -> DataFrame:
    sat = _v(spark, s, "sat_customer")
    w = Window.partitionBy("hk_customer").orderBy("effective_ts")
    versions = (
        sat.withColumn("valid_from", F.col("effective_ts"))
        .withColumn("valid_to", F.coalesce(F.lead("effective_ts").over(w), F.lit(HIGH_DATE).cast("timestamp")))
        .withColumn("version", F.row_number().over(w))
    )
    # first version is valid from the beginning of time: facts before the first known record still resolve
    first_ever = F.lit("1900-01-01").cast("timestamp")
    versions = versions.withColumn(
        "valid_from", F.when(F.col("version") == 1, first_ever).otherwise(F.col("valid_from")))
    pii = _latest(_v(spark, s, "sat_customer_pii"), "hk_customer").select("hk_customer", "date_of_birth")
    hub = _v(spark, s, "hub_customer").select("hk_customer", "customer_id")
    age = F.floor(F.months_between(F.current_date(), F.col("date_of_birth")) / 12)
    return (
        versions.join(hub, "hk_customer").join(pii, "hk_customer", "left")
        .select(
            F.xxhash64("customer_id", "valid_from").alias("customer_sk"),
            "customer_id", "city", "segment",
            F.when(age < 25, "18-24").when(age < 35, "25-34").when(age < 50, "35-49").when(age < 65, "50-64")
            .otherwise("65+").alias("age_band"),
            "version", "valid_from", "valid_to",
            (F.col("valid_to") == F.lit(HIGH_DATE).cast("timestamp")).alias("is_current"),
        )
    )


def dim_account(spark: SparkSession, s: Settings) -> DataFrame:
    acc = _latest(_v(spark, s, "sat_account"), "hk_account")
    holders = (
        _latest(_v(spark, s, "sat_account_holder"), "hk_account_holder").where("role = 'primary'")
        .join(_v(spark, s, "lnk_account_holder"), "hk_account_holder")
        .join(_v(spark, s, "hub_customer"), "hk_customer")
        .select("hk_account", F.col("customer_id").alias("primary_customer_id"))
        .dropDuplicates(["hk_account"])
    )
    n_holders = (_v(spark, s, "lnk_account_holder").groupBy("hk_account")
                 .agg(F.count("*").alias("holder_count")))
    return (
        _v(spark, s, "hub_account").join(acc, "hk_account", "left").join(holders, "hk_account", "left")
        .join(n_holders, "hk_account", "left")
        .select(
            F.xxhash64("account_id").alias("account_key"), "account_id",
            F.coalesce("product", F.lit("unknown")).alias("product"),
            F.coalesce("status", F.lit("unknown")).alias("status"),
            "currency", "opened_date", "primary_customer_id",
            F.coalesce("holder_count", F.lit(0)).alias("holder_count"),
            (F.coalesce("holder_count", F.lit(0)) > 1).alias("is_joint"),
        )
    )


def dim_merchant(spark: SparkSession, s: Settings) -> DataFrame:
    mcc = spark.createDataFrame([(k, v[0]) for k, v in MCC.items()], "mcc string, mcc_description string")
    m = _latest(_v(spark, s, "sat_merchant"), "hk_merchant")
    return (
        _v(spark, s, "hub_merchant").join(m, "hk_merchant", "left").join(mcc, "mcc", "left")
        .select(
            F.xxhash64("merchant_id").alias("merchant_key"), "merchant_id",
            F.coalesce("name", F.lit("Unknown merchant")).alias("name"),
            F.coalesce("mcc", F.lit("0000")).alias("mcc"),
            F.coalesce("mcc_description", F.lit("Unknown")).alias("mcc_description"),
            F.coalesce("city", F.lit("Unknown")).alias("city"),
            F.coalesce("country", F.lit("??")).alias("country"),
            F.col("name").isNotNull().alias("has_master_data"),
        )
    )


def dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    return (
        spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date")
        .select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
            F.year("date").alias("year"), F.quarter("date").alias("quarter"), F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"), F.weekofyear("date").alias("iso_week"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


def fct_payments(spark: SparkSession, s: Settings, dim_cust: DataFrame, dim_acc: DataFrame) -> DataFrame:
    sat = _v(spark, s, "sat_payment")
    per_payment = sat.groupBy("hk_payment").agg(
        F.min(F.when(F.col("event_type") == "authorized", F.col("effective_ts"))).alias("authorized_ts"),
        F.min(F.when(F.col("event_type") == "settled", F.col("effective_ts"))).alias("settled_ts"),
        F.min(F.when(F.col("event_type") == "reversed", F.col("effective_ts"))).alias("reversed_ts"),
        F.min("effective_ts").alias("first_event_ts"),
        F.max_by("amount", "effective_ts").alias("amount"),
        F.max_by("currency", "effective_ts").alias("currency"),
        F.max_by("channel", "effective_ts").alias("channel"),
    )
    fx = spark.createDataFrame(list(FX_TO_EUR.items()), "currency string, fx_to_eur double")
    lnk = _v(spark, s, "lnk_payment")
    acc_hub = _v(spark, s, "hub_account").select("hk_account", "account_id")
    mer_hub = _v(spark, s, "hub_merchant").select("hk_merchant", "merchant_id")
    base = (
        per_payment.join(lnk, "hk_payment")
        .join(acc_hub, "hk_account").join(mer_hub, "hk_merchant")
        .join(F.broadcast(fx), "currency", "left")
        .join(dim_acc.select("account_id", "account_key", "primary_customer_id"), "account_id", "left")
        .withColumn("event_ts", F.coalesce("authorized_ts", "first_event_ts"))
    )
    dc = dim_cust.select("customer_id", "customer_sk", "valid_from", "valid_to")
    # point-in-time (as-of) join: the customer version valid when the payment happened
    resolved = base.join(
        dc,
        (base.primary_customer_id == dc.customer_id)
        & (base.event_ts >= dc.valid_from) & (base.event_ts < dc.valid_to),
        "left",
    )
    return resolved.select(
        "payment_id",
        F.date_format("event_ts", "yyyyMMdd").cast("int").alias("date_key"),
        F.to_date("event_ts").alias("payment_date"),
        "account_key",
        F.coalesce("customer_sk", F.lit(-1).cast("bigint")).alias("customer_sk"),
        F.xxhash64("merchant_id").alias("merchant_key"),
        "channel", "currency", "amount",
        F.round(F.col("amount") * F.coalesce("fx_to_eur", F.lit(None)), 2).cast("decimal(18,2)").alias("amount_eur"),
        F.when(F.col("reversed_ts").isNotNull(), "reversed").when(F.col("settled_ts").isNotNull(), "settled")
        .otherwise("authorized").alias("status"),
        "authorized_ts", "settled_ts", "reversed_ts",
        ((F.unix_timestamp("settled_ts") - F.unix_timestamp("authorized_ts")) / 3600).alias("hours_to_settle"),
    )


def build_all(spark: SparkSession, s: Settings) -> dict[str, int]:
    dc, da = cached(dim_customer(spark, s)), cached(dim_account(spark, s))
    fct = cached(fct_payments(spark, s, dc, da))
    bounds = fct.agg(F.min("payment_date"), F.max("payment_date")).first()
    tables = {
        "dim_customer": dc,
        "dim_account": da,
        "dim_merchant": dim_merchant(spark, s),
        "dim_date": dim_date(spark, str(bounds[0]), str(bounds[1])),
    }
    out = {}
    for name, df in tables.items():
        _overwrite(df, s.t("gold", name))
        out[name] = spark.table(s.t("gold", name)).count()
    _overwrite(fct, s.t("gold", "fct_payments"), partition_by="payment_date")
    out["fct_payments"] = spark.table(s.t("gold", "fct_payments")).count()
    for df in (dc, da, fct):
        release(df)
    return out
