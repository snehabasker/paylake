-- Q: Spend per city — attributed to where the customer lived *when they paid* (SCD2, as-of) versus where they live
--    *now* (type-1 view). The difference is exactly what an SCD2 dimension protects.
-- Skills: SCD2 join via surrogate key, self-join to the current row, conditional aggregation.
WITH spend AS (
    SELECT f.amount_eur, c.customer_id, c.city AS city_at_payment
    FROM {gold.fct_payments} f
    JOIN {gold.dim_customer} c ON c.customer_sk = f.customer_sk
    WHERE f.status <> 'reversed'
),
current_city AS (
    SELECT customer_id, city AS city_now FROM {gold.dim_customer} WHERE is_current
),
by_city AS (
    SELECT city_at_payment AS city, SUM(amount_eur) AS spend_as_of, CAST(0 AS DECIMAL(28,2)) AS spend_current
    FROM spend GROUP BY city_at_payment
    UNION ALL
    SELECT cc.city_now, 0, SUM(s.amount_eur)
    FROM spend s JOIN current_city cc USING (customer_id) GROUP BY cc.city_now
)
SELECT city,
       SUM(spend_as_of)                          AS spend_as_of_eur,
       SUM(spend_current)                        AS spend_current_city_eur,
       SUM(spend_current) - SUM(spend_as_of)     AS restated_by_type1
FROM by_city
GROUP BY city
ORDER BY ABS(SUM(spend_current) - SUM(spend_as_of)) DESC, city
