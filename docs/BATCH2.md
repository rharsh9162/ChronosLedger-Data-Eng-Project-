# Batch 2 · late payment reconciliation

## Inputs and scope

Use one verified Batch 1 Silver and Gold pair. The Glue job checks both reports, their shared lineage and the six predecessor table counts. The generator supplies delayed payments plus deliberate replays, orphans and invalid records. Customers remain unchanged. Exact order and item replays are allowed. Valid new orders, changed key values and conflicting payment versions stop processing because the input has no change sequence.

## Run through Step Functions

Follow [the deployment and execution guide](PIPELINE.md). Both jobs use the same paired run ID. Supply the matching Batch 1 attempts.

## Query an existing combined Batch 2 run

Use this path only for the original single Glue job at commit `85fed42` that produced all four outputs under one attempt ID. The newer two-job workflow uses separate attempts. Keep the six Batch 1 tables in `chronosledger_dev` pointed at the baseline used by the merge.

1. In the same AWS account and region as your data, open CloudFormation and create a new standard stack named `chronosledger-dev-batch2-catalog`. Upload [the template](../infra/batch2_catalog.yaml). Enter the bare bucket name, paired manifest run ID and successful combined Glue job run ID including `jr_`. Use the verified output paths to check the values. Keep rollback enabled and review four Glue tables before submitting. This registers metadata without rerunning ETL.
2. After CREATE_COMPLETE, open Athena, select workgroup `chronosledger-dev`, data source `AwsDataCatalog` and database `chronosledger_dev`. Refresh to see ten tables. Run [the three partition repairs](../sql/register_batch2.sql) individually. For seed 42 expect 26 payment partitions, 26 fact partitions and 25 KPI partitions. The two extra partitions hold unknown dates. Transitions needs no repair.
3. Run [the comparison queries](../sql/compare_batches.sql) individually. Athena scans incur charges and results use S3. If counts are zero, stop and check the Glue table locations and partitions before continuing. Never repair a parent directory containing multiple attempts. If the new stack points at the wrong run, isolate and review its four metadata entries before recreating it. Preserve the S3 snapshots and Batch 1 stacks.

The expected net gain of 10,204 matches comes from 9,561 pending and 643 mismatched orders. Eight affected orders stayed mismatched. Silver includes R$16,397.97 of orphan payments excluded from the state KPIs. The last query checks the recorded transitions against both facts. The expected count also matters because an empty audit would report zero inconsistencies.

## How the merge works

- [Shared validation](../glue/silver.py) verifies the manifest and quarantines bad rows before comparing natural keys. Quarantine IDs use batch2/table/row. Spark subtract is SQL EXCEPT DISTINCT. Identical replay rows disappear. A remaining payment with a previously used (order_id, payment_sequential) fails as a conflict.
- [The merge](../glue/gold.py) uses a LEFT SEMI JOIN to select **all** payments and items for changed order IDs. Reuse the same Gold SQL for those orders. A LEFT ANTI JOIN preserves the unaffected facts. UNION BY NAME adds back recalculated rows.
- Recalculate only touched month/state groups, using every real order in each group. Distinct customers and rates cannot be added across deltas. Orphans remain in the fact and use unknown partitions. KPIs include only real orders.
- Computation is incremental. Physical output is a complete new snapshot of the three changed tables (payments, fact and KPIs). Other Silver tables stay on the original verified snapshot. At this training scale we read the six base tables and rewrite complete changed tables to simplify recovery. Do not union snapshot directories together.
- A retry starts from the same immutable Batch 1 reports and complete Batch 2 input, so an interrupted Silver write cannot mask a missing Gold change. Every Glue run uses its own directory. Ignore unsuccessful attempts, preserve previous readers and separately review cleanup. This is logical replay safety, not an atomic catalog swap.

## Seed 42 checks

Use the [offline Spark setup](GLUE.md) and run `python glue/check_batch2.py RUN_ID` on a paired generation. This verifies the replay against merged state and compares the incremental output with an independent full aggregation using the same business SQL.

Expect 208 rejects (84 orders, 83 items, 41 payments), 519 replayed payments and 10,493 accepted additions including 104 orphan payments. There are 103,981 valid payment records, 99,545 facts and 565 state/month rows. The 10,421 affected IDs touch 455 KPI groups. Real-order payments total R$16,008,872.12. Including orphans the fact total is R$16,025,270.09.

Of 9,670 previously pending orders, 9,561 match, 105 mismatch and four remain pending. Another 643 previously mismatched orders match. Final statuses are 98,362 matched, 1,075 mismatches, four unpaid and 104 orphans.
