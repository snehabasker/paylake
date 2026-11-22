"""Star schema: quality gates pass, SCD2 is well-formed, and facts attach to the customer version valid at payment
time."""

from pyspark.sql import functions as F

from paylake import quality
from tests.conftest import count


def test_gold_quality_gate_passes(spark, pipeline):
    results = quality.run_checks(spark, pipeline.settings, "gold")
    assert [r["check"] for r in results if not r["passed"] and r["severity"] == "error"] == []


def test_fact_grain_and_reconciliation(spark, pipeline):
    s = pipeline.settings
    fct = spark.table(s.t("gold", "fct_payments"))
    assert fct.count() == fct.select("payment_id").distinct().count() == count(spark, s.t("silver", "payments"))
    by_status_gold = {r[0]: r[1] for r in fct.groupBy("status").count().collect()}
    by_status_silver = {r[0]: r[1] for r in spark.table(s.t("silver", "payments")).groupBy("status").count().collect()}
    assert by_status_gold == by_status_silver


def test_point_in_time_customer_attribution(spark, pipeline):
    s = pipeline.settings
    dc = spark.table(s.t("gold", "dim_customer"))
    fct = spark.table(s.t("gold", "fct_payments"))
    joined = fct.join(dc, "customer_sk")
    outside = joined.where(~((F.col("authorized_ts") >= F.col("valid_from"))
                             & (F.col("authorized_ts") < F.col("valid_to"))))
    assert outside.where("authorized_ts IS NOT NULL").count() == 0
    # at least one payment is attributed to a non-current (historical) version — the point of SCD2
    assert joined.where("NOT is_current").count() > 0


def test_unknown_merchants_have_unknown_member_attributes(spark, pipeline):
    s = pipeline.settings
    dm = spark.table(s.t("gold", "dim_merchant"))
    unknown = dm.where("NOT has_master_data")
    assert unknown.count() > 0
    assert unknown.where("name != 'Unknown merchant' OR mcc_description != 'Unknown'").count() == 0


def test_amount_eur_conversion(spark, pipeline):
    s = pipeline.settings
    r = (spark.table(s.t("gold", "fct_payments")).where("currency = 'USD'")
         .select("amount", "amount_eur").first())
    assert r is not None and abs(float(r["amount"]) * 0.92 - float(r["amount_eur"])) < 0.01
