-- Use workgroup chronosledger-dev, AwsDataCatalog, chronosledger_dev.
-- Select ONE statement at a time. Disable result reuse for the scan comparison.

-- 1. Check registration before trusting COUNT(*). Expect 25 order partitions.
SHOW PARTITIONS chronosledger_dev.silver_orders;

-- 2. "$path" comes from Athena. This first snapshot has one file per month.
SELECT 'orders' AS dataset, count(*) AS row_count, count(DISTINCT "$path") AS file_count
FROM chronosledger_dev.silver_orders
UNION ALL
SELECT 'order_items', count(*), count(DISTINCT "$path")
FROM chronosledger_dev.silver_order_items
UNION ALL
SELECT 'order_payments', count(*), count(DISTINCT "$path")
FROM chronosledger_dev.silver_order_payments
UNION ALL
SELECT 'customers', count(*), count(DISTINCT "$path")
FROM chronosledger_dev.silver_customers
ORDER BY dataset;

-- 3. Count payment transactions at payment grain. Joining to items would inflate totals.
SELECT payment_type, count(*) AS transactions, sum(payment_value) AS payment_total
FROM chronosledger_dev.silver_order_payments
GROUP BY payment_type
ORDER BY payment_total DESC;

-- 4 and 5. Compare data scanned, keeping the projection identical.
-- Original Batch 1 expected total = 14416243.24.
SELECT sum(payment_value) AS payment_total
FROM chronosledger_dev.silver_order_payments;

-- The partition columns are strings. November 2017 expected total = 1074568.27.
SELECT sum(payment_value) AS payment_total
FROM chronosledger_dev.silver_order_payments
WHERE "year" = '2017' AND "month" = '11';
