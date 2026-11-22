-- Q: Daily spend per customer segment with day-over-day change and the same weekday last week.
-- Skills: LAG with offsets, week-over-week comparison, safe percentage change.
WITH d AS (
    SELECT c.segment, f.payment_date, SUM(f.amount_eur) AS spend_eur
    FROM {gold.fct_payments} f
    JOIN {gold.dim_customer} c ON c.customer_sk = f.customer_sk
    WHERE f.status <> 'reversed'
    GROUP BY c.segment, f.payment_date
)
SELECT segment,
       payment_date,
       spend_eur,
       LAG(spend_eur, 1) OVER (PARTITION BY segment ORDER BY payment_date)                         AS prev_day,
       ROUND(100 * (spend_eur / NULLIF(LAG(spend_eur, 1) OVER (PARTITION BY segment ORDER BY payment_date), 0)
                    - 1), 1)                                                                       AS dod_pct,
       LAG(spend_eur, 7) OVER (PARTITION BY segment ORDER BY payment_date)                         AS same_day_last_week
FROM d
ORDER BY segment, payment_date
