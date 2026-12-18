-- 08 / 09 | Use Athena after registering the Batch 1 and original combined Batch 2 snapshots.
-- These names are fixed baselines. scripts/final_demo.py registers the later automatic run
-- under separate demo names and compares its rows with the _b2 tables.
-- Run one SELECT (including its WITH clause) at a time in chronosledger-dev.
-- 1. Each snapshot already includes earlier payments. Compare, never add, these totals.
-- Each SELECT reduces one full snapshot to a single row before UNION ALL stacks the two
-- labelled summaries. COUNT(*) counts transactions, so an order paid twice contributes two.
-- With seed 42 the difference is 103,981 minus 93,488 = 10,493 new payments.
SELECT 'B1' AS snapshot_name, count(*) AS payments, sum(payment_value) AS paid
FROM chronosledger_dev.silver_order_payments
UNION ALL
SELECT 'B2', count(*), sum(payment_value)
FROM chronosledger_dev.silver_order_payments_b2
ORDER BY snapshot_name;

-- 2. Keep statuses that only exist in one batch, including new orphans.
-- The CTEs first reduce both facts to one row per status. If ORPHAN_PAYMENT exists only in B2,
-- the full join leaves the B1 side NULL. COALESCE chooses the available label and supplies
-- zero for the missing count. The subtraction is a net change, not a list of movements.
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
-- Double quotes reference column names. Grouping the old and new status together explains the
-- net change above. In the demo 9,561 pending and 643 mismatched orders became matched. Eight
-- affected orders stayed mismatched and do not increase the matched count.
SELECT "before" AS prior_status, "after" AS new_status, count(*) AS affected_ids
FROM chronosledger_dev.order_transitions_b2
GROUP BY "before", "after"
ORDER BY affected_ids DESC;

-- 4. Known orders only. Compare B2 paid here with Silver to isolate orphan money.
-- COUNT(*) counts state-month groups. SUM(total_orders) counts real orders. Subtract
-- known_order_paid from query 1 paid for the same batch to isolate orphan payments. The Batch
-- 2 difference was R$16,397.97. GMV stays fixed because the item values did not change.
SELECT 'B1' AS snapshot_name, count(*) AS state_months, sum(total_orders) AS orders,
       sum(gmv) AS gmv, sum(total_paid_total) AS known_order_paid
FROM chronosledger_dev.agg_state_monthly_kpis
UNION ALL
SELECT 'B2', count(*), sum(total_orders), sum(gmv), sum(total_paid_total)
FROM chronosledger_dev.agg_state_monthly_kpis_b2
ORDER BY snapshot_name;

-- 5. Check every logged transition against both snapshots, including NEW IDs.
-- Expect 10421 rows, 10421 unique IDs and zero inconsistencies for seed 42.
-- Start from the audit and preserve every entry with LEFT JOIN. A missing B1 status is
-- expected for NEW. A missing B2 row is an error. IS DISTINCT FROM compares even when a side
-- is NULL. CASE returns 1 only on errors, and COUNT skips the implicit NULL otherwise.
SELECT count(*) AS audit_rows, count(DISTINCT t.order_id) AS unique_ids,
       count(CASE WHEN b2.order_id IS NULL
                    OR t."before" IS DISTINCT FROM coalesce(b1.reconciliation_status, 'NEW')
                    OR t."after" IS DISTINCT FROM b2.reconciliation_status
                  THEN 1 END) AS inconsistencies
-- Check audit_rows and unique_ids as well as inconsistencies. An empty audit can return zero
-- errors. This check examines recorded transitions and cannot by itself detect a missing
-- affected ID.
FROM chronosledger_dev.order_transitions_b2 t
LEFT JOIN chronosledger_dev.fact_order_reconciliation b1 ON t.order_id = b1.order_id
LEFT JOIN chronosledger_dev.fact_order_reconciliation_b2 b2 ON t.order_id = b2.order_id;
