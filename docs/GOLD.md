# Batch 1 Gold · reconciliation and delivery performance

Follow [the shared pipeline guide](PIPELINE.md). The [Gold script](../glue/gold.py) reads the exact Silver attempt supplied by the workflow.

## Query both outputs

Create chronosledger-dev-gold-catalog from [gold_catalog.yaml](../infra/gold_catalog.yaml) using the same DataBucketName and RunId. For GoldAttemptId copy the **new successful Gold Glue run ID**. Verify both table roots in Glue. In Athena select chronosledger-dev, AwsDataCatalog and chronosledger_dev. Run [check_gold.sql](../sql/check_gold.sql) one statement at a time, starting with both MSCK statements. These discover Hive-style partitions within the two new table directories. Never point them at the parent of multiple attempts. Future snapshots need a deliberate partition switch. Query scan and storage charges apply.

## What to check

The Spark SQL aggregates each child before joining. An order with two items and two payments would otherwise produce four join rows. The fact keeps all order and payment IDs. Missing amounts default to zero. An orphan payment takes precedence, then an unpaid real order (including zero expected), then a match within one cent, otherwise mismatch. Missing actual or estimated delivery means both SLA fields are null. The late flag compares timestamps, while delay uses signed calendar days.

Monthly state groups count real orders only. The mismatch denominator includes pending orders. The late denominator counts only known outcomes. Distinct customers use customer_unique_id. Orphans remain visible in the fact. Compare the two paid totals only if there are no orphans.

Seed 42 local Spark results for Batch 1: 99,441 facts, 88,158 matched, 9,670 pending, 1,613 mismatched, zero orphan IDs, 565 KPI rows. Expected GMV is R$15,843,553.24 and paid is R$14,416,243.24. Run `python glue/check_gold.py RUN_ID` with the [Spark test environment](GLUE.md) to reproduce the fixture and generated-data checks in memory.
