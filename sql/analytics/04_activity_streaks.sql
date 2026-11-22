-- Q: Longest streak of consecutive days with at least one payment, per customer (gaps and islands).
-- Skills: the classic "date minus ROW_NUMBER" island key, then aggregate per island, then pick the max per group.
WITH active_days AS (
    SELECT DISTINCT c.customer_id, f.payment_date
    FROM {gold.fct_payments}  f
    JOIN {gold.dim_customer}  c ON c.customer_sk = f.customer_sk
),
islands AS (
    SELECT customer_id,
           payment_date,
           date_sub(payment_date, CAST(ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY payment_date) AS INT))
               AS island                  -- constant within a run of consecutive dates
    FROM active_days
),
streaks AS (
    SELECT customer_id, MIN(payment_date) AS streak_start, MAX(payment_date) AS streak_end, COUNT(*) AS days
    FROM islands
    GROUP BY customer_id, island
)
SELECT customer_id, streak_start, streak_end, days
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY days DESC, streak_start) AS rn
    FROM streaks
)
WHERE rn = 1
ORDER BY days DESC, customer_id
