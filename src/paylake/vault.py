"""Raw Data Vault 2.0, loaded from one silver batch at a time.

  hubs        one row per business key ever seen, from *any* source that carries it
  links       one row per relationship between hubs (account<->customer is many-to-many: joint accounts)
  satellites  descriptive attributes over time; a new row only when the attributes actually change (hashdiff)

Everything is insert-only. Every loader anti-joins against what is already there, so re-running a batch inserts
nothing — idempotent without deletes. Hash keys are MD5 over upper-cased, trimmed business keys joined with '||'
(the DV 2.0 convention); NULL parts become '-1'.

PII lives in its own satellite (`sat_customer_pii`) so it can be access-restricted or erased (GDPR) without
touching the rest of the customer history.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from paylake.config import Settings
from paylake.spark import cached, release

SRC_CORE = "core_banking"
SRC_SWITCH = "card_switch"


def hash_key(*cols: str | Column) -> Column:
    parts = [F.coalesce(F.upper(F.trim(F.col(c) if isinstance(c, str) else c)), F.lit("-1")) for c in cols]
    return F.md5(F.concat_ws("||", *parts))


def hash_diff(*cols: str) -> Column:
    parts = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("")) for c in cols]
    return F.md5(F.concat_ws("||", *parts))


@dataclass(frozen=True)
class Hub:
    name: str
    bk: str  # business key column


@dataclass(frozen=True)
class Link:
    name: str
    hubs: tuple[tuple[str, str], ...]  # (hub name, business key column) in hash order
    dependent_child: tuple[str, ...] = ()  # e.g. payment_id: part of the link's identity, not a hub


@dataclass(frozen=True)
class Sat:
    name: str
    parent_hk: str
    attrs: tuple[str, ...]


HUBS = {h.name: h for h in [Hub("hub_customer", "customer_id"), Hub("hub_account", "account_id"),
                             Hub("hub_merchant", "merchant_id")]}
LNK_HOLDER = Link("lnk_account_holder", (("hub_account", "account_id"), ("hub_customer", "customer_id")))
LNK_PAYMENT = Link("lnk_payment", (("hub_account", "account_id"), ("hub_merchant", "merchant_id")),
                   dependent_child=("payment_id",))


def _hk_col(hub_name: str) -> str:
    return "hk_" + hub_name.removeprefix("hub_")


def _lnk_hk(link: Link) -> str:
    return "hk_" + link.name.removeprefix("lnk_")


# --- generic loaders ----------------------------------------------------------------------------------------
def _append(spark: SparkSession, df: DataFrame, table: str) -> int:
    df = cached(df)
    n = df.count()
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
    elif n:
        df.write.format("delta").mode("append").saveAsTable(table)
    release(df)
    return n


def load_hub(spark: SparkSession, s: Settings, hub: Hub, sources: list[tuple[DataFrame, str]]) -> int:
    """sources: (dataframe carrying the business key, record_source)."""
    hk = _hk_col(hub.name)
    staged = None
    for df, rsrc in sources:
        part = (df.where(F.coalesce(F.trim(hub.bk), F.lit("")) != "")
                .select(F.upper(F.trim(hub.bk)).alias(hub.bk), F.lit(rsrc).alias("record_source")))
        staged = part if staged is None else staged.unionByName(part)
    w = Window.partitionBy(hub.bk).orderBy("record_source")
    new = (staged.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
           .select(hash_key(hub.bk).alias(hk), hub.bk, F.current_timestamp().alias("load_ts"), "record_source"))
    table = s.t("vault", hub.name)
    if spark.catalog.tableExists(table):
        new = new.join(spark.table(table).select(hk), hk, "left_anti")
    return _append(spark, new, table)


def load_link(spark: SparkSession, s: Settings, link: Link, df: DataFrame, rsrc: str) -> int:
    lhk = _lnk_hk(link)
    keys = [bk for _, bk in link.hubs] + list(link.dependent_child)
    new = (
        df.select(*keys).dropDuplicates(keys)
        .select(hash_key(*keys).alias(lhk),
                *[hash_key(bk).alias(_hk_col(h)) for h, bk in link.hubs],
                *link.dependent_child,
                F.current_timestamp().alias("load_ts"), F.lit(rsrc).alias("record_source"))
    )
    table = s.t("vault", link.name)
    if spark.catalog.tableExists(table):
        new = new.join(spark.table(table).select(lhk), lhk, "left_anti")
    return _append(spark, new, table)


def load_sat(spark: SparkSession, s: Settings, sat: Sat, df: DataFrame, hk_expr: Column, effective_col: str,
             rsrc: str) -> int:
    """Insert a row only where the attribute hash differs from the previous row of the same key (by
    effective time). Handles several changes per batch and late (out-of-order) arrivals."""
    hk = sat.parent_hk
    batch = (df.select(hk_expr.alias(hk), F.col(effective_col).alias("effective_ts"), *sat.attrs)
             .withColumn("hashdiff", hash_diff(*sat.attrs))
             .dropDuplicates([hk, "effective_ts", "hashdiff"]))
    table = s.t("vault", sat.name)
    cols = [hk, "effective_ts", "hashdiff", *sat.attrs]
    if spark.catalog.tableExists(table):
        existing = spark.table(table).select(*cols)
        batch = batch.join(existing.select(hk, "effective_ts", "hashdiff"), [hk, "effective_ts", "hashdiff"],
                           "left_anti")
        history = existing.join(batch.select(hk).distinct(), hk, "left_semi").withColumn("_new", F.lit(False))
        candidates = history.unionByName(batch.withColumn("_new", F.lit(True)))
    else:
        candidates = batch.withColumn("_new", F.lit(True))
    w = Window.partitionBy(hk).orderBy("effective_ts", F.col("_new").asc())
    new = (
        candidates.withColumn("_prev", F.lag("hashdiff").over(w))
        .where(F.col("_new") & (F.col("_prev").isNull() | (F.col("_prev") != F.col("hashdiff"))))
        .select(hk, F.current_timestamp().alias("load_ts"), F.lit(rsrc).alias("record_source"), *cols[1:])
    )
    return _append(spark, new, table)


# --- the model ----------------------------------------------------------------------------------------------
SAT_CUSTOMER = Sat("sat_customer", "hk_customer", ("city", "segment"))
SAT_CUSTOMER_PII = Sat("sat_customer_pii", "hk_customer", ("full_name", "email", "date_of_birth"))
SAT_ACCOUNT = Sat("sat_account", "hk_account", ("iban", "product", "currency", "status", "opened_date"))
SAT_MERCHANT = Sat("sat_merchant", "hk_merchant", ("name", "mcc", "city", "country"))
SAT_HOLDER = Sat("sat_account_holder", "hk_account_holder", ("role",))
SAT_PAYMENT = Sat("sat_payment", "hk_payment", ("event_type", "amount", "currency", "channel"))


def _silver(spark: SparkSession, s: Settings, entity: str, batch_date: str) -> DataFrame:
    t = s.t("silver", entity)
    return spark.table(t).where(F.col("_batch_date") == F.lit(batch_date).cast("date"))


def load_hubs(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, int]:
    cust = _silver(spark, s, "customers", batch_date)
    acc = _silver(spark, s, "accounts", batch_date)
    hold = _silver(spark, s, "account_holders", batch_date)
    mer = _silver(spark, s, "merchants", batch_date)
    ev = _silver(spark, s, "payment_events", batch_date)
    return {
        "hub_customer": load_hub(spark, s, HUBS["hub_customer"],
                                 [(cust, f"{SRC_CORE}.customers"), (hold, f"{SRC_CORE}.account_holders")]),
        "hub_account": load_hub(spark, s, HUBS["hub_account"],
                                [(acc, f"{SRC_CORE}.accounts"), (hold, f"{SRC_CORE}.account_holders"),
                                 (ev, f"{SRC_SWITCH}.payment_events")]),
        # merchants unknown to core banking still get a hub row: "all the data, all the time"
        "hub_merchant": load_hub(spark, s, HUBS["hub_merchant"],
                                 [(mer, f"{SRC_CORE}.merchants"), (ev, f"{SRC_SWITCH}.payment_events")]),
    }


def load_links(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, int]:
    hold = _silver(spark, s, "account_holders", batch_date)
    ev = _silver(spark, s, "payment_events", batch_date)
    return {
        LNK_HOLDER.name: load_link(spark, s, LNK_HOLDER, hold, f"{SRC_CORE}.account_holders"),
        LNK_PAYMENT.name: load_link(spark, s, LNK_PAYMENT, ev, f"{SRC_SWITCH}.payment_events"),
    }


def load_sats(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, int]:
    cust = _silver(spark, s, "customers", batch_date)
    acc = _silver(spark, s, "accounts", batch_date)
    hold = _silver(spark, s, "account_holders", batch_date)
    mer = _silver(spark, s, "merchants", batch_date)
    ev = _silver(spark, s, "payment_events", batch_date)
    pay_keys = [bk for _, bk in LNK_PAYMENT.hubs] + list(LNK_PAYMENT.dependent_child)
    core = SRC_CORE
    return {
        "sat_customer": load_sat(spark, s, SAT_CUSTOMER, cust, hash_key("customer_id"), "updated_at",
                                 f"{core}.customers"),
        "sat_customer_pii": load_sat(spark, s, SAT_CUSTOMER_PII, cust, hash_key("customer_id"), "updated_at",
                                     f"{core}.customers"),
        "sat_account": load_sat(spark, s, SAT_ACCOUNT, acc, hash_key("account_id"), "updated_at",
                                f"{core}.accounts"),
        "sat_merchant": load_sat(spark, s, SAT_MERCHANT, mer, hash_key("merchant_id"), "updated_at",
                                 f"{core}.merchants"),
        "sat_account_holder": load_sat(spark, s, SAT_HOLDER, hold, hash_key("account_id", "customer_id"),
                                       "updated_at", f"{core}.account_holders"),
        "sat_payment": load_sat(spark, s, SAT_PAYMENT, ev, hash_key(*pay_keys), "event_ts",
                                f"{SRC_SWITCH}.payment_events"),
    }


def build_all(spark: SparkSession, s: Settings, batch_date: str) -> dict[str, int]:
    # hubs -> links -> sats is the DV loading order (links reference hubs; sats reference hubs/links)
    return {**load_hubs(spark, s, batch_date), **load_links(spark, s, batch_date),
            **load_sats(spark, s, batch_date)}
