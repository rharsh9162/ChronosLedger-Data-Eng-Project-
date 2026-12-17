# Batch 1 · Glue PySpark to Silver

Run manually in your development account in Sydney. Keep SQS polling disabled. This job is independent of the readiness workflow. Use the same immutable run ID from the successful readiness execution.

## Upload just the two Python files

From the repository root in PowerShell, set your CLI profile and confirm the storage stack output matches your development bucket. Both uploads use conditional writes. If an object already exists, stop and compare versions. These keys are outside bronze/ so no intake messages should fire.

```powershell
$profileName = "my-aws-project"
$bucket = aws cloudformation describe-stacks --stack-name chronosledger-dev-storage --query "Stacks[0].Outputs[?OutputKey=='DataBucketName'].OutputValue | [0]" --output text --profile $profileName --region ap-southeast-2
$bucket
```

```powershell
aws s3api put-object --bucket $bucket --key scripts/batch1/batch1_silver.py --body glue/batch1_silver.py --if-none-match "*" --region ap-southeast-2 --profile $profileName
aws s3api put-object --bucket $bucket --key scripts/batch1/schemas.py --body src/schemas.py --if-none-match "*" --region ap-southeast-2 --profile $profileName
```

## Create one job

1. In CloudFormation create a new standard stack from [glue.yaml](../infra/glue.yaml). Name it `chronosledger-dev-glue`. Enter DataBucketName from storage and RunId without the run= prefix. Review the role and keep rollback enabled. Submit after acknowledging IAM creation.
2. The role lists this bucket, reads the selected Bronze run and scripts, and writes logs. Spark has read, write and delete access to the selected run's staging, Silver, quarantine and verification prefixes to support file commits. It cannot delete Bronze. Never put credentials in job arguments.
3. After CREATE_COMPLETE open Glue → ETL jobs → `chronosledger-dev-glue-batch1`. Check Glue 5.1, two G.1X workers, timeout 15 minutes, zero retries and one concurrent run. The template supplies schemas.py via --extra-py-files.
4. Review [Glue pricing](https://aws.amazon.com/glue/pricing/). At USD 0.44 per DPU-hour, two G.1X workers cost about USD 0.073 per five billed minutes, plus S3 and CloudWatch. Each run bills separately. A stopped run still incurs usage. No automatic schedule is configured.

## Run twice

- First choose Run with the default `--MODE` of `verify`. Under Runs open the output logs and find COUNT for each table, then BATCH1_FINISHED verify. This mode does not publish datasets. The job can still use temporary storage and logs.
- After all four counts match, choose Run with parameters for the same job and set `--MODE` to `silver` for this run only. Leave the other arguments intact. Check for QUALITY per table, SILVER_VERIFIED and a SUCCEEDED run. If the console only offers a default Run button, use the job's Actions menu or the CLI alternative below instead of editing the stack-managed defaults.

```powershell
aws glue start-job-run --job-name chronosledger-dev-glue-batch1 --arguments="--MODE=silver" --profile $profileName --region ap-southeast-2
```

| Table | CSV rows | Silver | Quarantine |
| --- | ---: | ---: | ---: |
| orders | 99,441 | 99,441 | 0 |
| order_items | 112,650 | 112,650 | 0 |
| order_payments | 93,497 | 93,488 | 9 |
| customers | 99,441 | 99,441 | 0 |

These totals apply to the original source and seed 42. Counts are checked before filtering. Read [the job](../glue/batch1_silver.py) in execution order.

- read_batch uses COUNT(*) on string columns. One unsplit CSV per table keeps source row numbering stable for this training dataset.
- classify builds CASE expressions and collects every reason. Monetary values become DECIMAL(18,2). Dates use the source wall clock. The nine zero payments retain raw fields, reason and record ID.
- prepare applies SELECT DISTINCT to normalized valid rows. GROUP BY natural key HAVING COUNT(*) > 1 blocks conflicting rows. Left joins propagate purchase dates. Unlinked records use unknown. Customers use their earliest linked purchase.
- publish writes Snappy Parquet partitioned by year and month, reads counts back, then writes a verification report. The single writer per table suits this small exercise. Revisit file sizes and parallelism before scaling.

## Verify and recover

Use the successful Glue job run ID for ATTEMPT. Inspect these prefixes in the development bucket.

```text
silver/batch1/run=RUN/attempt=ATTEMPT/TABLE/year=YYYY/month=MM/
quarantine/batch1/run=RUN/attempt=ATTEMPT/order_payments/
control/silver/batch1/run=RUN/attempt=ATTEMPT/verified/
```

Select exactly one successful, verified attempt. Never query all attempts together. Repeating a Silver run creates another isolated snapshot and costs storage. This is a Batch 1 snapshot, with no automatic current pointer, Batch 2 merge, catalog registration or Gold processing yet.

To stop, select the active run and choose Stop. If a run fails, inspect the error log, ignore partial prefixes and correct the cause before retrying. Keep a previous successful attempt selected. Stack rollback does not remove uploaded scripts or data. Inventory and approve cleanup separately.

## Optional offline test

With Python 3.11, Java 17 and PySpark 3.5.6 available, run `python glue/check_spark.py RUN_ID` from the repository root with generated inputs. This tests transformations in memory and skips AWS writes.
