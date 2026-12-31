"""Genie Agent definition as code: `bare` (tables only) and `curated` (business rules, joins, example SQL).

The bare variant is the baseline: the difference in score is what the curation is worth.
None of the example questions is a benchmark question (tests/test_genie.py checks this).
"""

from __future__ import annotations

import hashlib

TABLES = ("dim_account", "dim_customer", "dim_date", "dim_merchant", "fct_payments")

RULES = """Business rules for the payments data (synthetic retail bank, amounts in EUR unless asked otherwise):
- Spend means money customers paid: sum(amount_eur) where status is not 'reversed'.
- Revenue means settled money only: sum(amount_eur) where status = 'settled'.
- Always use amount_eur for totals; amount is in the original currency and must not be added across currencies.
- When one query returns several metrics, give each its own FILTER (WHERE ...) with its own status rule. Never reuse one
  status filter for both spend and revenue.
- Reversal rate = reversed payments divided by all payments.
- dim_customer keeps history: one row per version of a customer. Count customers with count(distinct customer_id),
  or filter is_current = true for today's situation.
- Joining fct_payments to dim_customer on customer_sk gives the city and segment at the time of payment. For where a
  customer lives today, join again to dim_customer on customer_id with is_current = true.
- Merchants with has_master_data = false are unknown merchants. Keep them in totals.
- If a question can't be answered from these tables, say so. Do not guess."""

EXAMPLES = [
    ("What was the daily spend per segment?",
     "SELECT f.payment_date, c.segment, SUM(f.amount_eur) AS spend_eur FROM {g}.fct_payments f "
     "JOIN {g}.dim_customer c ON f.customer_sk = c.customer_sk WHERE f.status <> 'reversed' "
     "GROUP BY f.payment_date, c.segment ORDER BY f.payment_date, c.segment"),
    ("What are the top 3 merchants by revenue in each country?",
     "SELECT m.country, m.merchant_id, m.name, SUM(f.amount_eur) AS revenue_eur FROM {g}.fct_payments f "
     "JOIN {g}.dim_merchant m ON f.merchant_key = m.merchant_key WHERE f.status = 'settled' "
     "GROUP BY m.country, m.merchant_id, m.name "
     "QUALIFY RANK() OVER (PARTITION BY m.country ORDER BY SUM(f.amount_eur) DESC) <= 3"),
    ("Show spend and revenue side by side per channel.",
     "SELECT channel, SUM(amount_eur) FILTER (WHERE status <> 'reversed') AS spend_eur, "
     "SUM(amount_eur) FILTER (WHERE status = 'settled') AS revenue_eur FROM {g}.fct_payments GROUP BY channel"),
    ("How many customers are in each segment today?",
     "SELECT segment, COUNT(DISTINCT customer_id) AS customers FROM {g}.dim_customer WHERE is_current "
     "GROUP BY segment"),
]

JOINS = [("dim_account", "account_key"), ("dim_customer", "customer_sk"), ("dim_date", "date_key"),
         ("dim_merchant", "merchant_key")]


def _id(text: str) -> str:
    return hashlib.md5(text.encode()).hexdigest()


def build(gold: str, curated: bool) -> dict:
    """gold: 'catalog.schema'. Lists are sorted because the API rejects unsorted ones."""
    space: dict = {"version": 2,
                   "data_sources": {"tables": [{"identifier": f"{gold}.{t}"} for t in TABLES]}}
    if not curated:
        return space
    examples = [{"id": _id(q), "question": [q], "sql": [sql.format(g=gold)]} for q, sql in EXAMPLES]
    joins = [{"id": _id("join" + dim),
              "left": {"identifier": f"{gold}.fct_payments", "alias": "fct_payments"},
              "right": {"identifier": f"{gold}.{dim}", "alias": dim},
              "sql": [f"`fct_payments`.`{key}` = `{dim}`.`{key}`",
                      "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]} for dim, key in JOINS]
    space["instructions"] = {
        "text_instructions": [{"id": _id("rules"), "content": [RULES]}],
        "example_question_sqls": sorted(examples, key=lambda e: e["id"]),
        "join_specs": sorted(joins, key=lambda j: j["id"]),
    }
    return space
