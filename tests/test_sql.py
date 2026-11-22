"""The advanced-SQL files, tested two ways: on tiny hand-made fixtures with answers worked out by hand (so a wrong
window frame fails), and on the real pipeline output (so every query runs against the actual schema)."""

from pathlib import Path

import pytest

from paylake.analytics import run_sql

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "analytics"
FILES = sorted(SQL_DIR.glob("*.sql"))


def sql(name: str) -> str:
    return (SQL_DIR / name).read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def fx(spark):
    """Fixture star schema in its own schema `fx`."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS fx")
    spark.createDataFrame(
        [(1, "A1"), (2, "A2")], "account_key bigint, account_id string").createOrReplaceTempView("fx_dim_account")
    spark.createDataFrame(
        [(10, "C1", "Delft", "retail", True), (11, "C2", "Breda", "retail", True)],
        "customer_sk bigint, customer_id string, city string, segment string, is_current boolean",
    ).createOrReplaceTempView("fx_dim_customer")
    spark.createDataFrame(
        [(100, "Grocery", "Shop A"), (101, "Grocery", "Shop B"), (102, "Grocery", "Shop C"),
         (103, "Grocery", "Shop D"), (104, "Fuel", "Pump")],
        "merchant_key bigint, mcc_description string, name string").createOrReplaceTempView("fx_dim_merchant")
    rows = [
        # payment, account, customer, merchant, date, ts, eur, status
        ("p1", 1, 10, 100, "2026-10-01", "2026-10-01 10:00:00", 10.0, "settled"),
        ("p2", 1, 10, 100, "2026-10-01", "2026-10-01 10:20:00", 20.0, "settled"),
        ("p3", 1, 10, 101, "2026-10-01", "2026-10-01 10:59:59", 30.0, "settled"),  # 3rd within 60m -> alert
        ("p4", 1, 10, 101, "2026-10-01", "2026-10-01 11:00:00", 5.0, "reversed"),  # 3 in window (p1 drops out)
        ("p5", 1, 10, 102, "2026-10-02", "2026-10-02 09:00:00", 30.0, "settled"),
        ("p6", 1, 10, 103, "2026-10-04", "2026-10-04 09:00:00", 1.0, "settled"),
        ("p7", 2, 11, 104, "2026-10-02", "2026-10-02 09:00:00", 50.0, "settled"),
        ("p8", 2, 11, 104, "2026-10-03", "2026-10-03 09:00:00", 50.0, "settled"),
        ("p9", 2, 11, 104, "2026-10-04", "2026-10-04 09:00:00", 50.0, "settled"),
    ]
    spark.createDataFrame(
        [(p, a, c, m, d, ts, eur, st) for p, a, c, m, d, ts, eur, st in rows],
        "payment_id string, account_key bigint, customer_sk bigint, merchant_key bigint, payment_date string, "
        "authorized_ts string, amount_eur double, status string",
    ).selectExpr("payment_id", "account_key", "customer_sk", "merchant_key", "CAST(payment_date AS date) payment_date",
                 "CAST(authorized_ts AS timestamp) authorized_ts", "CAST(amount_eur AS decimal(18,2)) amount_eur",
                 "status").createOrReplaceTempView("fx_fct_payments")
    return lambda layer, name: f"fx_{name}"


def test_running_spend(spark, fx):
    rows = run_sql(spark, sql("01_running_spend.sql"), fx).where("account_id = 'A1'").collect()
    got = [(str(r.payment_date), float(r.spend_eur), float(r.mtd_spend_eur)) for r in rows]
    assert got == [("2026-10-01", 60.0, 60.0), ("2026-10-02", 30.0, 90.0), ("2026-10-04", 1.0, 91.0)]
    assert float(rows[1].spend_7d_avg) == 45.0


def test_velocity_uses_time_not_rows(spark, fx):
    got = {(r.payment_id, r.payments_60m) for r in run_sql(spark, sql("02_velocity_alerts.sql"), fx).collect()}
    assert got == {("p3", 3), ("p4", 3)}  # p1 is exactly 60 min before p4 -> outside the window


def test_top_n_per_category(spark, fx):
    rows = run_sql(spark, sql("03_top_merchants_per_category.sql"), fx).collect()
    grocery = [(r.rnk, r.merchant) for r in rows if r.mcc_description == "Grocery"]
    # A=30, B=30 (p4 reversed is excluded: only settled), C=30, D=1 -> three-way tie at rank 1 (DENSE_RANK)
    assert grocery == [(1, "Shop A"), (1, "Shop B"), (1, "Shop C"), (2, "Shop D")]


def test_activity_streaks(spark, fx):
    got = {r.customer_id: (str(r.streak_start), r.days)
           for r in run_sql(spark, sql("04_activity_streaks.sql"), fx).collect()}
    assert got == {"C1": ("2026-10-01", 2), "C2": ("2026-10-02", 3)}


@pytest.mark.parametrize("path", FILES, ids=[p.name for p in FILES])
def test_every_query_runs_on_pipeline_output(spark, pipeline, path):
    df = run_sql(spark, path.read_text(encoding="utf-8"), pipeline.settings.t)
    assert df.columns  # parses, resolves, and executes
    df.limit(5).collect()


def test_dedup_query_agrees_with_merge(spark, pipeline):
    s = pipeline.settings
    q = run_sql(spark, sql("07_latest_event_dedup.sql"), s.t).select("payment_id", "status")
    merged = spark.table(s.t("silver", "payments")).select("payment_id", "status")
    assert q.exceptAll(merged).count() == 0 and merged.exceptAll(q).count() == 0
