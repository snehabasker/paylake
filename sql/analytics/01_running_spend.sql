-- Q: For every account and day: daily spend, running month-to-date spend, and a 7-day moving average.
-- Skills: CTE, aggregate-then-window, ROWS frames, PARTITION BY multiple keys.
-- Note: reversed payments don't count as spend.
WITH daily AS (
    SELECT a.account_id,
           f.payment_date,
           SUM(f.amount_eur) AS spend_eur,
           COUNT(*)          AS payments
    FROM {gold.fct_payments} f
    JOIN {gold.dim_account}  a ON a.account_key = f.account_key
    WHERE f.status <> 'reversed'
    GROUP BY a.account_id, f.payment_date
)
SELECT account_id,
       payment_date,
       spend_eur,
       payments,
       SUM(spend_eur) OVER (PARTITION BY account_id, date_trunc('MONTH', payment_date)
                            ORDER BY payment_date
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)        AS mtd_spend_eur,
       ROUND(AVG(spend_eur) OVER (PARTITION BY account_id
                                  ORDER BY payment_date
                                  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2)       AS spend_7d_avg
FROM daily
ORDER BY account_id, payment_date
