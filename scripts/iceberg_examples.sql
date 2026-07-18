-- Execute with: docker compose exec airflow-scheduler spark-sql -f /opt/spark/jobs/../../scripts/iceberg_examples.sql
-- If using spark-sql interactively, paste the statements below.

SELECT * FROM lakehouse.silver.sales_enriched.snapshots ORDER BY committed_at DESC;
SELECT * FROM lakehouse.silver.sales_enriched.history ORDER BY made_current_at DESC;
SELECT * FROM lakehouse.silver.sales_enriched.files ORDER BY file_size_in_bytes DESC LIMIT 20;

-- Replace the id with one returned by the snapshots metadata table.
SELECT count(*) FROM lakehouse.silver.sales_enriched VERSION AS OF 123456789;

-- Timestamp time travel.
SELECT count(*) FROM lakehouse.silver.sales_enriched TIMESTAMP AS OF '2026-01-01 00:00:00';

-- Compatible schema evolution (the ingestion helper does this automatically for new Raw columns).
ALTER TABLE lakehouse.silver.sales_enriched ADD COLUMN promotion_code string;

-- Hidden partition evolution; existing files remain valid under their previous spec.
ALTER TABLE lakehouse.silver.sales_enriched ADD PARTITION FIELD months(sold_date);

