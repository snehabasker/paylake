-- Q: Settlement SLA per channel: median and p95 hours from authorisation to settlement, share settled within 36h,
--    and reversal rate.
-- Skills: percentile_approx, FILTER clause (conditional aggregates), NULLIF to avoid divide-by-zero.
SELECT channel,
       COUNT(*)                                                                    AS payments,
       ROUND(percentile_approx(hours_to_settle, 0.5), 1)                           AS median_hours,
       ROUND(percentile_approx(hours_to_settle, 0.95), 1)                          AS p95_hours,
       ROUND(100.0 * COUNT(*) FILTER (WHERE hours_to_settle <= 36)
                   / NULLIF(COUNT(*) FILTER (WHERE settled_ts IS NOT NULL), 0), 1) AS pct_within_36h,
       ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'reversed') / COUNT(*), 2)    AS pct_reversed
FROM {gold.fct_payments}
GROUP BY channel
ORDER BY channel
