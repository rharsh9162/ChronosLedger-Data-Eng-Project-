# Query the verified Batch 1 snapshot

Use Sydney and the development account. The [CloudFormation template](../infra/catalog.yaml) creates one Glue database, four external table definitions and a dedicated Athena workgroup. Silver stays in S3. Glue stores the schema and the directory for each table. Athena reads those directories through the catalog. No crawler or Glue ETL rerun is required.

## Create the stack

1. Identify the successful Silver attempt using the job's SILVER_VERIFIED report. Check the corresponding control/silver/batch1/run=RUN/attempt=ATTEMPT/verified/ prefix. Keep these identifiers private.
2. In CloudFormation choose Create stack → With new resources → Upload a template file. Choose catalog.yaml and name the stack `chronosledger-dev-catalog`. Set DataBucketName from the storage stack, RunId from the manifest and AttemptId from the successful Silver Glue job run (including jr_). Enter just the values, without run= or attempt=.
3. Review six resources. Keep rollback enabled. The workgroup enforces SSE-S3 query results in athena-results/chronosledger-dev/ in the same bucket. The per-query cutoff is 100 MiB, not a monthly budget. Athena scans, S3 requests and storage, and Glue catalog usage may incur charges. Restrict access to query results as carefully as to input data.
4. After CREATE_COMPLETE open Glue → Data Catalog → Databases → chronosledger_dev → Tables. Check each Location ends in the correct run, attempt and table folder. The year and month strings are partition keys derived from directory names. purchase_date is a date in the Parquet file. Identifiers and payment_installments remain strings. Monetary values use decimal(18,2).

## Register partitions

Open Athena → Query editor. Switch to workgroup chronosledger-dev, data source AwsDataCatalog, database chronosledger_dev. The workgroup supplies the result location. Run the four statements in [register_batch1.sql](../sql/register_batch1.sql) separately. They match the original seed 42 snapshot. For a different dataset first compare the directory names with your successful attempt and adjust the partition list.

The ADD IF NOT EXISTS statements create metadata only. Athena constructs year=YYYY/month=MM/ under the table Location. This is explicit registration. A crawler infers schema, MSCK REPAIR discovers folders recursively, and projection calculates paths at query time. Explicit registration uses the measured months and keeps the partitions visible to other catalog clients.

**Do not repoint these tables to a new attempt in place.** Existing partition locations can keep pointing at the previous files. IF NOT EXISTS does not update them. For a later release, stage a new table version or explicitly update and verify all locations before switching readers.

## Verify in Athena

Run [check_silver.sql](../sql/check_silver.sql) one statement at a time. The following numbers are expected from the verified Batch 1 run.

| Dataset | Rows | Files |
| --- | ---: | ---: |
| orders | 99,441 | 25 |
| order_items | 112,650 | 24 |
| order_payments | 93,488 | 25 |
| customers | 99,441 | 25 |

The payment query counts transactions, not distinct orders. Disable result reuse for the last two queries. Compare Data scanned and retain both execution IDs privately. Calculate the percentage reduction as 100 × (1 − filtered bytes / all bytes) when the full scan is nonzero. The date filter prunes S3 partitions before reading Parquet.

If a table returns zero, inspect SHOW PARTITIONS and the table location before rerunning ETL. For access errors, check the selected region, workgroup, S3 result path and Lake Formation grants. Cancel a running query from Athena if needed. Leave the stack and objects in place for separately approved cleanup. CloudFormation rollback does not undo manually executed SQL or remove stored results.
