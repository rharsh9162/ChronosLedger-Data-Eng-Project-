-- Run separately in chronosledger-dev after the two tables point at one verified Gold attempt.
-- Only inspect the leaf table directories. These partitions use Hive key=value paths.
MSCK REPAIR TABLE chronosledger_dev.fact_order_reconciliation;

MSCK REPAIR TABLE chronosledger_dev.agg_state_monthly_kpis;

-- Confirm one fact per order ID, including any orphan payment IDs.
SELECT reconciliation_status, count(*) AS facts, count(DISTINCT order_id) AS ids,
       sum(expected_total) AS gmv, sum(paid_total) AS paid
FROM chronosledger_dev.fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status;

-- Monthly percentages already use their own denominators. Do not average them across states.
SELECT purchase_year, purchase_month, customer_state, total_orders, gmv, total_paid_total,
       unique_customers, mismatch_rate_pct, late_delivery_rate_pct
FROM chronosledger_dev.agg_state_monthly_kpis
WHERE purchase_year = '2017' AND purchase_month = '11'
ORDER BY gmv DESC;

-- This Batch 1 has no orphan payments, so both totals should tie to the fact.
SELECT sum(total_orders) AS orders, sum(gmv) AS gmv, sum(total_paid_total) AS paid
FROM chronosledger_dev.agg_state_monthly_kpis;
