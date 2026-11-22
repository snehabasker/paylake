-- Q: Current status of each payment straight from the raw event log — the interview classic "latest row per key".
--    Must agree with silver.payments (built with MERGE) — the test suite checks that it does.
-- Skills: ROW_NUMBER dedup with a deterministic tie-breaker. (Databricks SQL/Snowflake: QUALIFY rn = 1.)
SELECT payment_id, event_type AS status, event_ts AS status_ts
FROM (
    SELECT payment_id, event_type, event_ts,
           ROW_NUMBER() OVER (
               PARTITION BY payment_id
               ORDER BY CASE event_type WHEN 'reversed' THEN 3 WHEN 'settled' THEN 2 ELSE 1 END DESC,
                        event_ts DESC, event_id DESC
           ) AS rn
    FROM {silver.payment_events}
)
WHERE rn = 1
