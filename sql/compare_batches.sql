-- Run one SELECT (including its WITH clause) at a time in chronosledger-dev.
-- 1. Each snapshot already includes earlier payments. Compare, never add, these totals.
SELECT 'B1' AS snapshot_name, count(*) AS payments, sum(payment_value) AS paid
FROM chronosledger_dev.silver_order_payments
UNION ALL
SELECT 'B2', count(*), sum(payment_value)
FROM chronosledger_dev.silver_order_payments_b2
ORDER BY snapshot_name;

-- 2. Keep statuses that only exist in one batch, including new orphans.
WITH b1 AS (
    SELECT reconciliation_status, count(*) AS n
    FROM chronosledger_dev.fact_order_reconciliation
    GROUP BY reconciliation_status
), b2 AS (
    SELECT reconciliation_status, count(*) AS n
    FROM chronosledger_dev.fact_order_reconciliation_b2
    GROUP BY reconciliation_status
)
SELECT coalesce(b1.reconciliation_status, b2.reconciliation_status) AS status_name,
       coalesce(b1.n, 0) AS batch1, coalesce(b2.n, 0) AS batch2,
       coalesce(b2.n, 0) - coalesce(b1.n, 0) AS net_change
FROM b1 FULL OUTER JOIN b2 ON b1.reconciliation_status = b2.reconciliation_status
ORDER BY net_change DESC;

-- 3. Only affected IDs appear here. A recalculation can leave the status unchanged.
SELECT "before" AS prior_status, "after" AS new_status, count(*) AS affected_ids
FROM chronosledger_dev.order_transitions_b2
GROUP BY "before", "after"
ORDER BY affected_ids DESC;

-- 4. Known orders only. Compare B2 paid here with Silver to isolate orphan money.
SELECT 'B1' AS snapshot_name, count(*) AS state_months, sum(total_orders) AS orders,
       sum(gmv) AS gmv, sum(total_paid_total) AS known_order_paid
FROM chronosledger_dev.agg_state_monthly_kpis
UNION ALL
SELECT 'B2', count(*), sum(total_orders), sum(gmv), sum(total_paid_total)
FROM chronosledger_dev.agg_state_monthly_kpis_b2
ORDER BY snapshot_name;

-- 5. Check every logged transition against both snapshots, including NEW IDs.
-- Expect 10421 rows, 10421 unique IDs and zero inconsistencies for seed 42.
SELECT count(*) AS audit_rows, count(DISTINCT t.order_id) AS unique_ids,
       count(CASE WHEN b2.order_id IS NULL
                    OR t."before" IS DISTINCT FROM coalesce(b1.reconciliation_status, 'NEW')
                    OR t."after" IS DISTINCT FROM b2.reconciliation_status
                  THEN 1 END) AS inconsistencies
FROM chronosledger_dev.order_transitions_b2 t
LEFT JOIN chronosledger_dev.fact_order_reconciliation b1 ON t.order_id = b1.order_id
LEFT JOIN chronosledger_dev.fact_order_reconciliation_b2 b2 ON t.order_id = b2.order_id;
