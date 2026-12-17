# Batch 1 Gold · reconciliation and delivery performance

Use the existing Sydney development account and a single verified Silver attempt. Keep SQS polling disabled. This manual snapshot precedes Batch 2 processing and automated orchestration.

## Build the snapshot

1. Confirm your Silver report under control/silver/batch1/run=RUN/attempt=ATTEMPT/verified/ matches the four catalog locations. Store the three CloudFormation parameter values from the Silver catalog stack in a private output/catalog-input.json object using the original parameter names DataBucketName, RunId and AttemptId.
2. From the project root, upload [the job](../glue/batch1_gold.py) once. Replace the AWS profile if needed. Conditional upload stops on an existing key.

```powershell
$cfg = Get-Content output/catalog-input.json -Raw | ConvertFrom-Json
aws s3api put-object --bucket $cfg.DataBucketName --key scripts/gold/batch1_gold.py --body glue/batch1_gold.py --if-none-match "*" --profile my-aws-project --region ap-southeast-2
```

3. In CloudFormation create chronosledger-dev-gold using [gold.yaml](../infra/gold.yaml) with those three parameters. Review IAM and retain rollback. The job role can list the bucket, read its script, the selected Silver snapshot and its report, write logs, and manage files in this run's Gold, control/gold and staging prefixes. It cannot overwrite Silver.
4. After CREATE_COMPLETE, open Glue → ETL jobs → chronosledger-dev-gold-batch1. Check two G.1X workers, 15-minute timeout, no automatic retries. At USD 0.44 per DPU-hour five billed minutes cost about USD 0.073 plus S3 and logging charges. Run once. Monitor output for GOLD_CHECK and GOLD_VERIFIED. Use Stop if needed.
5. Require SUCCEEDED and the report under control/gold/batch1/run=RUN/attempt=GOLD_JOB_RUN_ID/verified/. An interrupted write leaves an isolated attempt. Ignore partial outputs. Retry only after identifying the cause. No automatic cleanup or current-snapshot switch occurs.

## Query both outputs

Create chronosledger-dev-gold-catalog from [gold_catalog.yaml](../infra/gold_catalog.yaml) using the same DataBucketName and RunId. For GoldAttemptId copy the **new successful Gold Glue run ID**. Verify both table roots in Glue. In Athena select chronosledger-dev, AwsDataCatalog and chronosledger_dev. Run [check_gold.sql](../sql/check_gold.sql) one statement at a time, starting with both MSCK statements. These discover Hive-style partitions within the two new table directories. Never point them at the parent of multiple attempts. Future snapshots need a deliberate partition switch. Query scan and storage charges apply.

## What to check

The Spark SQL aggregates each child before joining. An order with two items and two payments would otherwise produce four join rows. The fact keeps all order and payment IDs. Missing amounts default to zero. An orphan payment takes precedence, then an unpaid real order (including zero expected), then a match within one cent, otherwise mismatch. Missing actual or estimated delivery means both SLA fields are null. The late flag compares timestamps, while delay uses signed calendar days.

Monthly state groups count real orders only. The mismatch denominator includes pending orders. The late denominator counts only known outcomes. Distinct customers use customer_unique_id. Orphans remain visible in the fact. Compare the two paid totals only if there are no orphans.

Seed 42 local Spark results for Batch 1: 99,441 facts, 88,158 matched, 9,670 pending, 1,613 mismatched, zero orphan IDs, 565 KPI rows. Expected GMV is R$15,843,553.24 and paid is R$14,416,243.24. Run `python glue/check_gold.py RUN_ID` with the [Spark test environment](GLUE.md) to reproduce the fixture and generated-data checks in memory.
