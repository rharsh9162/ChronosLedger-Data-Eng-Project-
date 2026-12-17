# Batch 1 · Silver validation

Use [the shared pipeline](PIPELINE.md) for deployment. The optional manual verify mode checks counts only. Step Functions runs Silver with validation included.

| Table | CSV rows | Silver | Quarantine |
| --- | ---: | ---: | ---: |
| orders | 99,441 | 99,441 | 0 |
| order_items | 112,650 | 112,650 | 0 |
| order_payments | 93,497 | 93,488 | 9 |
| customers | 99,441 | 99,441 | 0 |

These totals apply to the original source and seed 42. Counts are checked before filtering. Read [the job](../glue/silver.py) in execution order.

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
