"""Data Vault invariants: hubs hold every business key exactly once (from any source), satellites only store real
changes, loads are insert-only and idempotent, and late/out-of-order data lands correctly."""

from datetime import datetime

from pyspark.sql import functions as F

from paylake import vault
from paylake.config import Settings
from paylake.spark import ensure_schemas
from tests.conftest import count


def test_hubs_cover_all_business_keys_once(spark, pipeline):
    s = pipeline.settings
    cust = spark.table(s.t("silver", "customers")).select("customer_id")
    holders = spark.table(s.t("silver", "account_holders")).select("customer_id")
    assert count(spark, s.t("vault", "hub_customer")) == cust.union(holders).distinct().count()
    ev_merchants = spark.table(s.t("silver", "payment_events")).select("merchant_id")
    master = spark.table(s.t("silver", "merchants")).select("merchant_id")
    assert count(spark, s.t("vault", "hub_merchant")) == ev_merchants.union(master).distinct().count()


def test_unknown_merchants_are_in_hub_without_satellite(spark, pipeline):
    s = pipeline.settings
    orphans = (spark.table(s.t("vault", "hub_merchant"))
               .join(spark.table(s.t("vault", "sat_merchant")), "hk_merchant", "left_anti"))
    assert orphans.count() > 0
    assert orphans.where(~F.col("merchant_id").startswith("M9")).count() == 0  # generator's orphan id range
    assert set(r[0] for r in orphans.select("record_source").distinct().collect()) == {"card_switch.payment_events"}


def test_joint_accounts_link_several_customers(spark, pipeline):
    s = pipeline.settings
    per_account = spark.table(s.t("vault", "lnk_account_holder")).groupBy("hk_account").count()
    assert per_account.where("count > 1").count() > 0


def test_satellite_versions_equal_distinct_changes(spark, pipeline):
    s = pipeline.settings
    distinct_changes = (spark.table(s.t("silver", "customers"))
                        .select("customer_id", "updated_at", "city", "segment").distinct())
    # every customer CDC row in this generator changes city or segment, so each is a new version
    assert count(spark, s.t("vault", "sat_customer")) == distinct_changes.count()
    moved = spark.table(s.t("vault", "sat_customer")).groupBy("hk_customer").count().where("count > 1")
    assert moved.count() > 0


def test_hash_key_is_dv2_md5(spark):
    row = spark.createDataFrame([(" c000001 ",)], "id string").select(vault.hash_key("id").alias("hk")).first()
    import hashlib

    assert row["hk"] == hashlib.md5(b"C000001").hexdigest()


def test_reloading_a_batch_inserts_nothing(spark, pipeline):
    s = pipeline.settings
    names = ["hub_customer", "hub_account", "hub_merchant", "lnk_account_holder", "lnk_payment", "sat_customer",
             "sat_customer_pii", "sat_account", "sat_merchant", "sat_account_holder", "sat_payment"]
    before = {n: count(spark, s.t("vault", n)) for n in names}
    vault.build_all(spark, s, pipeline.batches[2])
    assert {n: count(spark, s.t("vault", n)) for n in names} == before


def test_satellite_handles_out_of_order_and_repeated_changes(spark, pipeline):
    s = Settings(catalog=None, landing="", checkpoints="", use_autoloader=False)
    spark.sql("DROP TABLE IF EXISTS vault.sat_unit_test")
    sat = vault.Sat("sat_unit_test", "hk_customer", ("city",))

    def load(rows):
        df = spark.createDataFrame(rows, "customer_id string, updated_at timestamp, city string")
        return vault.load_sat(spark, s, sat, df, vault.hash_key("customer_id"), "updated_at", "unit")

    d = lambda day: datetime(2026, 10, day)  # noqa: E731
    ensure_schemas(spark, s)
    assert load([("C1", d(1), "Delft"), ("C1", d(3), "Delft"), ("C1", d(5), "Breda")]) == 2  # d3 is no change
    assert load([("C1", d(5), "Breda")]) == 0  # replay
    assert load([("C1", d(7), "Breda")]) == 0  # same attributes, later date: not a change
    assert load([("C1", d(4), "Leiden")]) == 1  # late arrival in the middle of history is a real change
    hist = [r["city"] for r in spark.table("vault.sat_unit_test").orderBy("effective_ts").collect()]
    assert hist == ["Delft", "Leiden", "Breda"]
    spark.sql("DROP TABLE vault.sat_unit_test")


def test_pii_only_in_pii_satellite(spark, pipeline):
    s = pipeline.settings
    for t in ["sat_customer", "hub_customer"]:
        assert not {"email", "full_name", "date_of_birth"} & set(spark.table(s.t("vault", t)).columns)
    for t in ["dim_customer", "fct_payments", "dim_account"]:
        assert not {"email", "full_name", "date_of_birth", "iban"} & set(spark.table(s.t("gold", t)).columns)
