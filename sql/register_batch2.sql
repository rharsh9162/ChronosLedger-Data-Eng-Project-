-- Run one statement at a time after the Batch 2 catalog stack succeeds.
-- Only these three tables have Hive key=value folders. Transitions is flat.
MSCK REPAIR TABLE chronosledger_dev.silver_order_payments_b2;

MSCK REPAIR TABLE chronosledger_dev.fact_order_reconciliation_b2;

MSCK REPAIR TABLE chronosledger_dev.agg_state_monthly_kpis_b2;
