-- Q: Top 3 merchants by settled revenue in each merchant category, with their share of the category.
-- Skills: top-N per group (DENSE_RANK vs ROW_NUMBER — ties!), ratio-to-total with an unbounded window.
WITH rev AS (
    SELECT m.mcc_description,
           m.name                AS merchant,
           SUM(f.amount_eur)     AS revenue_eur
    FROM {gold.fct_payments} f
    JOIN {gold.dim_merchant} m ON m.merchant_key = f.merchant_key
    WHERE f.status = 'settled'
    GROUP BY m.mcc_description, m.name
),
ranked AS (
    SELECT *,
           DENSE_RANK() OVER (PARTITION BY mcc_description ORDER BY revenue_eur DESC)   AS rnk,
           revenue_eur / SUM(revenue_eur) OVER (PARTITION BY mcc_description)          AS share
    FROM rev
)
SELECT mcc_description, rnk, merchant, revenue_eur, ROUND(100 * share, 1) AS pct_of_category
FROM ranked
WHERE rnk <= 3
ORDER BY mcc_description, rnk, merchant
