-- Q: Fraud velocity rule — flag every payment that is the 3rd (or later) payment on the same account within a
--    rolling 60 minutes.
-- Skills: RANGE frame over time (not rows!), interval arithmetic, filtering on a window result.
-- Why RANGE: "the last 3 rows" is not "the last 60 minutes" — rows can be hours apart.
WITH p AS (
    SELECT f.payment_id,
           a.account_id,
           f.authorized_ts,
           f.amount_eur,
           unix_timestamp(f.authorized_ts) AS ts_s
    FROM {gold.fct_payments} f
    JOIN {gold.dim_account}  a ON a.account_key = f.account_key
    WHERE f.authorized_ts IS NOT NULL
),
w AS (
    SELECT *,
           COUNT(*)        OVER (PARTITION BY account_id ORDER BY ts_s RANGE BETWEEN 3599 PRECEDING AND CURRENT ROW)
               AS payments_60m,
           SUM(amount_eur) OVER (PARTITION BY account_id ORDER BY ts_s RANGE BETWEEN 3599 PRECEDING AND CURRENT ROW)
               AS amount_60m
    FROM p
)
SELECT payment_id, account_id, authorized_ts, amount_eur, payments_60m, amount_60m
FROM w
WHERE payments_60m >= 3
ORDER BY account_id, authorized_ts
