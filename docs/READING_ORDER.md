# ChronosLedger reading order

Read [the architecture](../README.md) and [the order model](ORDER_MODEL.md) first. Use this as a reading sequence, not a deployment script. Opening files is enough. Running the uploader, staging script, DDL or demo can change AWS resources or incur charges.

**For the first sitting**, start with the keys in [schemas.py](../src/schemas.py), then follow [batch generation](../scripts/generate_batches.py) → [upload](../scripts/upload_batches.py) → [intake](../infra/intake.yaml) → [workflow](../infra/workflow.json) → [Silver](../glue/silver.py) → [Gold](../glue/gold.py) → [comparison SQL](../sql/compare_batches.sql) → [demo](../scripts/final_demo.py). Return to the full sequence below for the tests and infrastructure.

Track one order with a late payment. On each file ask what calls it, what it reads, what it changes and which check catches an error. Keep the paired run ID separate from the individual Silver and Gold job attempts.


## 1. Understand the data before the cloud

| Step | Open this file | What to follow |
|---:|---|---|
| 1 | [requirements.txt](../requirements.txt) | Check the Pandas dependency. Glue supplies Spark separately. Local Spark checks need their own Java and PySpark environment. |
| 2 | [src/__init__.py](../src/__init__.py) | See why importing the package does no work. Modules run explicitly from the repository root. |
| 3 | [src/schemas.py](../src/schemas.py) | Write down the grain and natural key of each table. Pay attention to (order_id, payment_sequential). |
| 4 | [scripts/profile_data.py](../scripts/profile_data.py) | Follow load_table → profile_table → profile_links. How do source counts, nulls and relationships shape validation? |
| 5 | [scripts/audit_joins.py](../scripts/audit_joins.py) | Look at what happens to money when two child tables are joined directly to one order. |
| 6 | [examples/order_grain.py](../examples/order_grain.py) | Optional shortcut. Trace the same join multiplication in a tiny in-memory SQL example. |
| 7 | [examples/payment_arrivals.py](../examples/payment_arrivals.py) | Optional shortcut. Trace one order from pending to paid and through a replay. |

## 2. Build two arrivals from one source

| Step | Open this file | What to follow |
|---:|---|---|
| 8 | [scripts/generate_batches.py](../scripts/generate_batches.py) | Start at generate, then split_payments and make_batch2. Locate delayed payments, intentional replays, orphans and corrupt rows. Read the manifest last. |
| 9 | [tests/test_generate_batches.py](../tests/test_generate_batches.py) | Check which properties of generation the tests enforce. Distinguish a stable seed from a unique run ID. |
| 10 | [src/validation.py](../src/validation.py) | Follow validate. Compare a missing column with a malformed row. This is the local Pandas check. |
| 11 | [scripts/validate_batches.py](../scripts/validate_batches.py) | Follow process from a generated directory through validation to the printed counts. No local Silver layer is created. |
| 12 | [tests/test_validation.py](../tests/test_validation.py) | Start with fixture and change one field mentally. Predict the rejection reason before reading the assertion. |

## 3. Follow one upload into the queue

| Step | Open this file | What to follow |
|---:|---|---|
| 13 | [infra/storage.json](../infra/storage.json) | Find the data bucket, public access controls, lifecycle and Bronze notification prefix. Trace how the queue ARN is supplied. |
| 14 | [infra/messaging.json](../infra/messaging.json) | Follow the bucket's permission to send, the source queue's visibility timeout and its redrive policy. Distinguish the DLQ from a workflow failure. |
| 15 | [scripts/upload_batches.py](../scripts/upload_batches.py) | Read plan → check → upload. Find the AWS CLI boundary and why the manifest arrives last. |
| 16 | [tests/test_upload_batches.py](../tests/test_upload_batches.py) | Inspect how the uploader is tested without uploading data. Look for safeguards around incomplete or repeated uploads. |
| 17 | [examples/sqs_event.json](../examples/sqs_event.json) | Unwrap the SQS Records array, the body string and the inner S3 Records. This console sample lacks the real mapping ARN and follows the preview path. |

## 4. Connect Lambda and Step Functions

| Step | Open this file | What to follow |
|---:|---|---|
| 18 | [infra/intake.yaml](../infra/intake.yaml) | Read the inline Python starting at handler. Follow dispatch → start_pipeline for SQS, then check_run → validate_manifest for a direct workflow invocation. Read the IAM policy and mapping last. |
| 19 | [tests/test_intake.py](../tests/test_intake.py) | Compare the preview, real queue-shaped event and workflow payload. Find the tests for historical events, duplicates and failed starts. |
| 20 | [infra/workflow.json](../infra/workflow.json) | Begin at Definition.StartAt. Follow CheckReadiness → RouteReadiness → RunSilver → SilverRunId → UseId → RunGold → GoldRunId → PublishedId. Then inspect alternate IDs, Retry and Catch. |
| 21 | [tests/test_pipeline.py](../tests/test_pipeline.py) | Check how the tests enforce waiting for Glue, passing the Silver attempt and permitting argument overrides. |

## 5. Understand Silver and its publication boundary

| Step | Open this file | What to follow |
|---:|---|---|
| 22 | [scripts/stage_pipeline.ps1](../scripts/stage_pipeline.ps1) | Find the three uploaded Python files and the protection against overwriting a different release. |
| 23 | [infra/glue.yaml](../infra/glue.yaml) | Map the job's script location, extra Python file and default vs fixed arguments to the workflow. The historical job name includes batch1 even for Batch 2. |
| 24 | [glue/silver.py](../glue/silver.py) | Read main first. Batch 1 follows read_batch → classify → prepare → publish. Batch 2 follows incremental → merge_payments → added_rows. Find where affected IDs and the final verification report are written. |
| 25 | [glue/check_spark.py](../glue/check_spark.py) | Read the in-memory Spark checks for fan-out, partition keys and nine rejected Batch 1 payments. |
| 26 | [tests/test_glue_publication.py](../tests/test_glue_publication.py) | Inspect the mocked writes and read-back checks. Why should a failed write prevent the verified marker? |

## 6. Understand Gold and incremental reconciliation

| Step | Open this file | What to follow |
|---:|---|---|
| 27 | [infra/gold.yaml](../infra/gold.yaml) | Trace the default Silver attempt, the per-execution override and which prefixes the role may read or write. |
| 28 | [glue/gold.py](../glue/gold.py) | Start with FACT_SQL and KPI_SQL, then build. Follow main → load_increment → reconcile → validate for Batch 2. Find orphan handling, delivery dates and the touched state-month groups. |
| 29 | [glue/check_gold.py](../glue/check_gold.py) | Work through fixture and its expected statuses before looking at the full dataset. |
| 30 | [tests/test_handoff.py](../tests/test_handoff.py) | Trace how the Gold reader confirms the correct Silver attempt and rejects mismatched predecessors. |
| 31 | [glue/check_batch2.py](../glue/check_batch2.py) | Separate the two proofs. Replay against already merged state must add nothing. Incremental output must also agree with full recomputation. |

## 7. Make the snapshots queryable

| Step | Open this file | What to follow |
|---:|---|---|
| 32 | [infra/catalog.yaml](../infra/catalog.yaml) | Map Silver schemas and S3 table roots to the Athena database and workgroup. Check how query costs are bounded. |
| 33 | [sql/register_batch1.sql](../sql/register_batch1.sql) | Examine one ALTER statement. Follow the year and month values to their partition directories. |
| 34 | [sql/check_silver.sql](../sql/check_silver.sql) | Check partitions, distinct file paths, row counts and payment-method totals. Explain how a table can exist yet return zero rows. |
| 35 | [infra/gold_catalog.yaml](../infra/gold_catalog.yaml) | Identify the fact grain, KPI grain, decimal columns and purchase-month partition keys. |
| 36 | [sql/check_gold.sql](../sql/check_gold.sql) | Trace MSCK, status counts and state-month metrics. Compare order totals with payments. |
| 37 | [infra/batch2_catalog.yaml](../infra/batch2_catalog.yaml) | Identify the original combined job's four baseline tables. Its shared attempt differs from the current workflow's two attempts. |
| 38 | [sql/register_batch2.sql](../sql/register_batch2.sql) | Find the three partition repairs. The flat transitions table needs none. |
| 39 | [sql/compare_batches.sql](../sql/compare_batches.sql) | Read all five queries individually. Explain why the full outer join preserves new orphan payments and why the audit uses null-safe comparison. |

## 8. Finish with the end-to-end proof

| Step | Open this file | What to follow |
|---:|---|---|
| 40 | [scripts/final_demo.py](../scripts/final_demo.py) | Start at main and trace check_pair → publish → compare_sql → query → queue_test. It publishes separate demo tables after Gold, measures scanned bytes and optionally exercises redrive. |
| 41 | [tests/test_final_demo.py](../tests/test_final_demo.py) | Check the wrong lineage, table collision and busy queue safeguards. Distinguish mocked tests from the live results below. |

## What the completed run proves

The automatic run produced 99,545 reconciliation facts and 565 KPI groups. The saved Athena evidence shows zero differences in both directions for payments, facts, KPIs and transitions against the original Batch 2 snapshot. Expected value was R$15,843,553.24 and total paid was R$16,025,270.09. Matching totals alone could have hidden offsetting mistakes.

The demo grouped 208 rejected rows by reason. The orders had 42 invalid timestamps and 42 missing IDs. Items had 41 negative freight values and 42 negative prices. Payments had 41 nonpositive values.

The same Gold aggregation scanned 840,588 bytes across all months and 63,574 bytes for November 2017, a 92.44% reduction in scanned bytes. This is a scan comparison, not a measured billing reduction.

The queue test observed one visible DLQ message and a healthy duplicate acknowledgement. That proves the intake checks for this test. Downstream Glue recovery is a separate exercise. The queue test leaves its failed message for inspection. Do not rerun it against a busy DLQ.

See [the demo guide](FINAL_DEMO.md) for reproduction and [the workflow guide](PIPELINE.md) for recovery. The original query IDs and execution-specific paths stay in the private output/final-evidence.json file.

## Final self-check

Explain why 9,666 pending orders left the pending state but the matched count rose by 10,204. Of the pending orders, 9,561 matched and 105 became mismatches. Another 643 previous mismatches resolved. Then explain why an SQS duplicate, a full workflow replay and a new payment with an existing key are three different cases.
