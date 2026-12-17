# Batch 2 · late payment reconciliation

## Inputs and scope

Use one verified Batch 1 Silver and Gold pair. The Glue job checks both reports, their shared lineage and the six predecessor table counts. The generator supplies delayed payments plus deliberate replays, orphans and invalid records. Customers remain unchanged. Exact order and item replays are allowed. Valid new orders, changed key values and conflicting payment versions stop processing because the input has no change sequence.

## Run manually in Sydney

1. Confirm both Gold tables point at the verified Batch 1 attempt. Keep SQS polling disabled. The current Lambda handler accepts Batch 1 only. Bronze notifications can accumulate and expire after seven days. Never enable this handler against the Batch 2 messages.
2. Prepare a private `output/batch2-input.json` with DataBucketName, BaseRunId (Batch 1 run), RunId (Batch 2 run), AttemptId (Batch 1 Silver job ID) and GoldAttemptId (Batch 1 Gold job ID). Both source runs use the same generated ID for the original demo. For a new generation use its new RunId and retain the original BaseRunId.
3. From the project root run `./scripts/stage_batch2.ps1` in PowerShell. This uploads four Python files to scripts/batch2/ and three CSVs plus their final manifest to bronze/batch2/run=RUN/. Conditional writes stop on existing keys. This script is for initial staging only. After partial failure, inventory what uploaded and complete only missing files after checking contents. For a fresh data replay use the existing Python uploader with a new source run ID instead of uploading scripts again.
4. Create the CloudFormation stack `chronosledger-dev-batch2` from [batch2.yaml](../infra/batch2.yaml). Paste the five private values. Review the Glue role. It can list the bucket, read pinned predecessor artifacts, incoming CSVs and scripts, and manage files under this run's Batch 2 output and temporary prefixes. It cannot delete or overwrite Bronze or Batch 1. Keep rollback enabled and acknowledge IAM creation.
5. Open Glue → ETL jobs → `chronosledger-dev-batch2-merge` and run once after CREATE_COMPLETE. Two G.1X workers cost approximately USD 0.073 per five billed minutes at USD 0.44 per DPU-hour, plus S3, SQS and logs. One concurrent run, zero retries and a 15-minute timeout are configured. Stop the job from Runs if necessary.
6. Require SUCCEEDED, BATCH2_VERIFIED in output logs and control/batch2/run=RUN/attempt=JOB/verified/. Keep order-level transitions private under the sibling transitions/ path. Only after verification, register the new outputs separately from the original catalog. This job does not switch the live catalog, acknowledge SQS or start Step Functions.

## How the merge works

- [Shared validation](../glue/batch1_silver.py) verifies the manifest and quarantines bad rows before comparing natural keys. Quarantine IDs use batch2/table/row. Spark subtract is SQL EXCEPT DISTINCT. Identical replay rows disappear. A remaining payment with a previously used (order_id, payment_sequential) fails as a conflict.
- [The merge](../glue/batch2.py) uses a LEFT SEMI JOIN to select **all** payments and items for changed order IDs. Reuse the same Gold SQL for those orders. A LEFT ANTI JOIN preserves the unaffected facts. UNION BY NAME adds back recalculated rows.
- Recalculate only touched month/state groups, using every real order in each group. Distinct customers and rates cannot be added across deltas. Orphans remain in the fact and use unknown partitions. KPIs include only real orders.
- Computation is incremental. Physical output is a complete new snapshot of the three changed tables (payments, fact and KPIs). Other Silver tables stay on the original verified snapshot. At this training scale we read the six base tables and rewrite complete changed tables to simplify recovery. Do not union snapshot directories together.
- A retry starts from the same immutable Batch 1 reports and complete Batch 2 input, so an interrupted Silver write cannot mask a missing Gold change. Every Glue run uses its own directory. Ignore unsuccessful attempts, preserve previous readers and separately review cleanup. This is logical replay safety, not an atomic catalog swap.

## Seed 42 checks

Use the [offline Spark setup](GLUE.md) and run `python glue/check_batch2.py RUN_ID` on a paired generation. This verifies the replay against merged state and compares the incremental output with an independent full aggregation using the same business SQL.

Expect 208 rejects (84 orders, 83 items, 41 payments), 519 replayed payments and 10,493 accepted additions including 104 orphan payments. There are 103,981 valid payment records, 99,545 facts and 565 state/month rows. The 10,421 affected IDs touch 455 KPI groups. Real-order payments total R$16,008,872.12. Including orphans the fact total is R$16,025,270.09.

Of 9,670 previously pending orders, 9,561 match, 105 mismatch and four remain pending. Another 643 previously mismatched orders match. Final statuses are 98,362 matched, 1,075 mismatches, four unpaid and 104 orphans.
