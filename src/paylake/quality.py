"""Data-quality gates between layers. Each check is a SQL query that returns the number of violating rows; results are
appended to `ops.dq_results` (an audit trail per run), and any failing `error` check stops the pipeline — so a bad
batch never reaches the marts. `warn` checks are recorded but don't block.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from paylake.config import Settings


@dataclass(frozen=True)
class Check:
    name: str
    sql: str  # returns one row, one column: number of violations. {t:layer.name} placeholders.
    severity: str = "error"


def _unique(table: str, key: str) -> Check:
    return Check(f"{table}.{key} unique",
                 f"SELECT count(*) FROM (SELECT {key} FROM {{{table}}} GROUP BY {key} HAVING count(*) > 1)")


def _not_null(table: str, col: str) -> Check:
    return Check(f"{table}.{col} not null", f"SELECT count(*) FROM {{{table}}} WHERE {col} IS NULL")


def _fk(child: str, col: str, parent: str, pcol: str | None = None) -> Check:
    pcol = pcol or col
    return Check(f"{child}.{col} -> {parent}",
                 f"SELECT count(*) FROM {{{child}}} c LEFT ANTI JOIN {{{parent}}} p ON c.{col} = p.{pcol}")


CHECKS: dict[str, list[Check]] = {
    "silver": [
        _unique("silver.payment_events", "event_id"),
        _unique("silver.payments", "payment_id"),
        _not_null("silver.payments", "account_id"),
        Check("silver.payments status consistent with timestamps",
              "SELECT count(*) FROM {silver.payments} WHERE (status = 'reversed') != (reversed_ts IS NOT NULL)"),
        Check("silver.payment_events amount > 0", "SELECT count(*) FROM {silver.payment_events} WHERE amount <= 0"),
        Check("quarantine rate below 2% of payment events",
              "SELECT CASE WHEN q * 1.0 / nullif(q + v, 0) > 0.02 THEN 1 ELSE 0 END FROM "
              "(SELECT count(*) q FROM {silver.quarantine} WHERE entity = 'payment_events') "
              "CROSS JOIN (SELECT count(*) v FROM {silver.payment_events})", "warn"),
    ],
    "vault": [
        _unique("vault.hub_customer", "hk_customer"),
        _unique("vault.hub_customer", "customer_id"),
        _unique("vault.hub_account", "hk_account"),
        _unique("vault.hub_merchant", "hk_merchant"),
        _unique("vault.lnk_payment", "hk_payment"),
        _unique("vault.lnk_payment", "payment_id"),
        _unique("vault.lnk_account_holder", "hk_account_holder"),
        _fk("vault.lnk_payment", "hk_account", "vault.hub_account"),
        _fk("vault.lnk_payment", "hk_merchant", "vault.hub_merchant"),
        _fk("vault.lnk_account_holder", "hk_customer", "vault.hub_customer"),
        _fk("vault.sat_customer", "hk_customer", "vault.hub_customer"),
        _fk("vault.sat_payment", "hk_payment", "vault.lnk_payment"),
        Check("vault.sat_customer no identical consecutive versions",
              "SELECT count(*) FROM (SELECT hashdiff, lag(hashdiff) OVER (PARTITION BY hk_customer "
              "ORDER BY effective_ts) prev FROM {vault.sat_customer}) WHERE hashdiff = prev"),
    ],
    "gold": [
        _unique("gold.fct_payments", "payment_id"),
        _unique("gold.dim_customer", "customer_sk"),
        _fk("gold.fct_payments", "account_key", "gold.dim_account"),
        _fk("gold.fct_payments", "merchant_key", "gold.dim_merchant"),
        _fk("gold.fct_payments", "date_key", "gold.dim_date"),
        Check("gold.fct_payments customer resolved as-of", "SELECT count(*) FROM {gold.fct_payments} "
              "WHERE customer_sk = -1"),
        Check("gold.dim_customer exactly one current row per customer",
              "SELECT count(*) FROM (SELECT customer_id FROM {gold.dim_customer} GROUP BY customer_id "
              "HAVING count_if(is_current) != 1)"),
        Check("gold.dim_customer no overlapping versions",
              "SELECT count(*) FROM {gold.dim_customer} a JOIN {gold.dim_customer} b "
              "ON a.customer_id = b.customer_id AND a.customer_sk != b.customer_sk "
              "AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to"),
        Check("reconcile: fact rows = silver payments",
              "SELECT abs((SELECT count(*) FROM {gold.fct_payments}) - (SELECT count(*) FROM {silver.payments}))"),
        Check("reconcile: fact amount = silver amount",
              "SELECT CASE WHEN (SELECT sum(amount) FROM {gold.fct_payments}) = "
              "(SELECT sum(amount) FROM {silver.payments}) THEN 0 ELSE 1 END"),
        Check("gold.fct_payments amount_eur known", "SELECT count(*) FROM {gold.fct_payments} "
              "WHERE amount_eur IS NULL", "warn"),
    ],
}


class QualityGateFailed(RuntimeError):
    pass


def _render(sql: str, s: Settings) -> str:
    import re

    return re.sub(r"\{(\w+)\.(\w+)\}", lambda m: s.t(m.group(1), m.group(2)), sql)


def run_checks(spark: SparkSession, s: Settings, layer: str, batch_date: str | None = None,
               raise_on_error: bool = True) -> list[dict]:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    results = []
    for c in CHECKS[layer]:
        violations = int(spark.sql(_render(c.sql, s)).first()[0] or 0)
        results.append({"layer": layer, "check": c.name, "severity": c.severity, "violations": violations,
                        "passed": violations == 0, "batch_date": batch_date, "checked_at": now})
    (spark.createDataFrame(results, "layer string, check string, severity string, violations long, passed boolean, "
                                    "batch_date string, checked_at timestamp")
     .write.format("delta").mode("append").saveAsTable(s.t("ops", "dq_results")))
    failed = [r for r in results if not r["passed"] and r["severity"] == "error"]
    if failed and raise_on_error:
        raise QualityGateFailed("; ".join(f"{r['check']} ({r['violations']})" for r in failed))
    return results
