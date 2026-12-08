-- Spend by category, today (partition pruning on event date)
SELECT category, COUNT(*) AS txns, ROUND(SUM(amount), 2) AS total_inr
FROM local.analytics.silver_transactions
WHERE event_time >= current_date()
GROUP BY category
ORDER BY total_inr DESC;

-- Top merchants by volume — the skew case the job handles
SELECT payee_name, COUNT(*) AS txns, ROUND(SUM(amount), 2) AS total_inr
FROM local.analytics.silver_transactions
GROUP BY payee_name
ORDER BY txns DESC
LIMIT 10;

-- Spend bands: where does the money actually go?
SELECT spend_band, COUNT(*) AS txns, ROUND(AVG(amount), 2) AS avg_amount
FROM local.analytics.silver_transactions
GROUP BY spend_band;

-- Iceberg time travel: what did silver look like an hour ago?
-- (replace <snapshot-id> from: SELECT * FROM local.analytics.silver_transactions.snapshots)
-- SELECT COUNT(*) FROM local.analytics.silver_transactions VERSION AS OF <snapshot-id>;
