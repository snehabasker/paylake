"""Silver against ground truth: every injected defect is quarantined with the right reason, every re-delivery is
dropped, nothing valid is lost, and re-running a batch changes nothing."""

import json
from decimal import Decimal

from pyspark.sql import Row
from pyspark.sql import functions as F

from paylake import silver
from tests.conftest import count


def test_payment_event_quarantine_matches_manifest(spark, pipeline):
    s = pipeline.settings
    for m in pipeline.manifests:
        got = {r["reason"]: r["n"] for r in spark.table(s.t("silver", "quarantine"))
               .where(f"entity = 'payment_events' AND _batch_date = '{m['batch_date']}'")
               .groupBy("reason").agg(F.count("*").alias("n")).collect()}
        assert got == {k: v for k, v in m["payment_events"]["quarantine"].items() if v}, m["batch_date"]


def test_every_valid_event_lands_once(spark, pipeline):
    s = pipeline.settings
    for m in pipeline.manifests:
        pe = m["payment_events"]
        got = count(spark, s.t("silver", "payment_events"), f"_batch_date = '{m['batch_date']}'")
        # in-batch copies collapse to one row; copies of yesterday's events are dropped (already in silver)
        assert got == pe["valid_new"], m["batch_date"]
    total = spark.table(s.t("silver", "payment_events"))
    assert total.count() == total.select("event_id").distinct().count()


def test_customer_cleaning_matches_manifest(spark, pipeline):
    s = pipeline.settings
    for m in pipeline.manifests:
        bd = m["batch_date"]
        assert count(spark, s.t("silver", "customers"), f"_batch_date = '{bd}'") == m["customers"]["valid_distinct"]
        assert count(spark, s.t("silver", "quarantine"),
                     f"entity = 'customers' AND _batch_date = '{bd}' AND reason = 'missing_customer_id'") == 2
    cities = {r[0] for r in spark.table(s.t("silver", "customers")).select("city").distinct().collect()}
    assert all(c == c.strip() and c[0].isupper() and not c.isupper() for c in cities), cities


def test_parsing_rules(spark):
    lines = [
        {"event_id": "E1", "payment_id": "p1", "account_id": "a1", "merchant_id": "m1", "event_type": "Authorized",
         "amount": "12,50", "currency": "eur", "channel": "POS", "event_ts": "2026-10-01T10:00:00+01:00"},
        {"event_id": "E2", "payment_id": "p2", "account_id": "a1", "merchant_id": "m1", "event_type": "settled",
         "amount": 7, "currency": "EUR", "channel": "ecom", "event_ts": "2026-10-01 09:00:00"},
        {"event_id": "E3", "payment_id": "p3", "account_id": None, "merchant_id": "m1", "event_type": "settled",
         "amount": "1.00", "currency": "EUR", "channel": "ecom", "event_ts": "2026-10-01T09:00:00Z"},
        {"event_id": "E4", "payment_id": "p4", "account_id": "a1", "merchant_id": "m1", "event_type": "settled",
         "amount": "-3", "currency": "EUR", "channel": "ecom", "event_ts": "2026-10-01T09:00:00Z"},
        {"event_id": "E5", "payment_id": "p5", "account_id": "a1", "merchant_id": "m1", "event_type": "settled",
         "amount": "3", "currency": "EUR", "channel": "ecom", "event_ts": "2026-10-09T09:00:00Z"},
    ]
    raw = [json.dumps(x) for x in lines] + ['{"event_id": "E6", "pay', json.dumps(lines[0])]
    df = spark.createDataFrame(
        [Row(value=v, _source_file="f", _batch_date=None, _ingested_at=None) for v in raw],
        "value string, _source_file string, _batch_date date, _ingested_at timestamp")
    good, bad = silver.clean_payment_events(df, "2026-10-01")
    g = {r["event_id"]: r for r in good.collect()}
    assert set(g) == {"E1", "E2"}  # E1 delivered twice -> once
    assert g["E1"]["amount"] == Decimal("12.50") and g["E1"]["currency"] == "EUR"
    assert g["E1"]["event_type"] == "authorized" and g["E1"]["payment_id"] == "P1"
    assert str(g["E1"]["event_ts"]) == "2026-10-01 09:00:00"  # +01:00 normalised to UTC
    assert str(g["E2"]["event_ts"]) == "2026-10-01 09:00:00"  # no zone = UTC by contract
    assert sorted(r["_reason"] for r in bad.collect()) == [
        "bad_amount", "future_timestamp", "malformed_json", "missing_account_id"]


def test_merge_is_idempotent_and_order_independent(spark, pipeline):
    s = pipeline.settings
    t = s.t("silver", "payments")
    before = spark.table(t).drop("_updated_at").orderBy("payment_id").collect()
    for bd in reversed(pipeline.batches):  # replay every batch, newest first
        silver.merge_payments(spark, s, bd)
    after = spark.table(t).drop("_updated_at").orderBy("payment_id").collect()
    assert before == after


def test_rerunning_a_batch_changes_nothing(spark, pipeline):
    s = pipeline.settings
    bd = pipeline.batches[1]
    tables = ["payment_events", "customers", "accounts", "quarantine", "payments"]
    before = {x: count(spark, s.t("silver", x)) for x in tables}
    silver.build_all(spark, s, bd)
    assert {x: count(spark, s.t("silver", x)) for x in tables} == before


def test_payment_status_reflects_late_events(spark, pipeline):
    s = pipeline.settings
    p = spark.table(s.t("silver", "payments"))
    assert p.where("status = 'settled'").count() > 0 and p.where("status = 'reversed'").count() > 0
    assert p.where("settled_ts IS NOT NULL AND settled_ts < authorized_ts").count() == 0
