# ChronosLedger final demonstration

## Existing Sydney deployment

Use the project AWS CLI v2 profile in the same account as the CloudFormation stacks. Check the identity locally before continuing. The intake trigger must be enabled and the automatic Batch 2 workflow must have succeeded. Keep the original Batch 2 catalog tables pinned. The private output/workflow-batch2.json contains the original paired inputs from [the deployment guide](PIPELINE.md). Keep it out of Git.

Run once from the repository root in PowerShell:

```powershell
.\.venv\Scripts\python.exe -m scripts.final_demo --publish --test-dlq
```

Use --profile YOUR_PROFILE for another CLI profile. Omit --test-dlq for analytics only. The command never starts Glue directly. It reads the automatic execution and both verification reports, creates seven external demo tables in chronosledger_dev and runs three repairs and nine aggregate queries through the capped chronosledger-dev workgroup. Each attempt has its own table names. Rerunning publication reuses matching locations. Existing baseline tables and Parquet files remain unchanged. Athena scans, S3 requests and storage, CloudWatch, Lambda and SQS can incur charges. See output/final-evidence.json for query text, execution IDs, aggregate results and scan bytes. Keep that file private.

## Present the results

1. Show [the data flow](../README.md), [storage lifecycle](../infra/storage.json), [queue policy](../infra/messaging.json), [intake permissions](../infra/intake.yaml) and [workflow role](../infra/workflow.json). Show only redacted screenshots. Batch 1 and Batch 2 share one run ID. Silver validates natural keys and records invalid rows. Gold aggregates items and payments separately before joining at order grain.
2. Show [the comparison SQL](../sql/compare_batches.sql). The seed 42 baseline has 9,670 unpaid orders. Of those, 9,561 match after the delayed payments, 105 mismatch and four remain pending. Another 643 mismatches resolve. The 104 new orphans are visible in the fact but excluded from state KPIs. Demonstrate the same IDs privately with the query below. Never commit the results.
3. Open Step Functions history for the automatic run. Follow the Silver attempt into Gold. Each replay starts from the same pinned Batch 1 pair. Verify four zero differences from the two-way EXCEPT ALL checks, 99,545 facts, R$15,843,553.24 expected and R$16,025,270.09 paid. This compares every row including duplicates. A suppressed duplicate start alone would not prove financial correctness.
4. Show rejection reasons for the 84 orders, 83 items and 41 payments. Compare the full Gold scan with November 2017 using the same columns. Show the actual bytes and percentage saved from the demo output.
5. The optional live test sends one deliberately malformed envelope and one valid duplicate notification to an idle project queue. Expect Lambda errors for the malformed message, an already_exists acknowledgement for the healthy duplicate and one DLQ message after five receives. Allow roughly 30–45 minutes at 360 seconds visibility. The test observes counts and logs without reading or deleting the DLQ body. It leaves the test message for inspection. Never purge the queue. Avoid concurrent uploads during this test.

```sql
SELECT substr(t.order_id, 1, 8) AS sample_id,
       a.reconciliation_status AS prior_status, b.reconciliation_status AS new_status,
       a.paid_total AS prior_paid, b.paid_total AS new_paid
FROM chronosledger_dev.order_transitions_b2 t
JOIN chronosledger_dev.fact_order_reconciliation a ON t.order_id = a.order_id
JOIN chronosledger_dev.fact_order_reconciliation_b2 b ON t.order_id = b.order_id
WHERE a.reconciliation_status = 'UNPAID_PENDING'
ORDER BY t.order_id LIMIT 5;
```

## Failure recovery and limits

- If the automatic execution is missing, check the queue mapping, cutoff and manifest key. A manual workflow is independent of the automatic name. Do not blindly resend. Failed SQS handoffs retry. An accepted handoff ends queue ownership. Later failures require Step Functions and Glue recovery as described in [the runbook](PIPELINE.md).
- If publication stops, inspect the failed Athena query and compare table locations. Rerun --publish alone after fixing the issue. Only use a complete passing evidence set. A failed demo cannot change the baseline. If redrive times out, inspect the queue and Lambda logs before sending anything else.
- This lab assumes one seed 42 pair and Athena engine 3. The two batches are intentionally sequenced. Batch 2 uses explicitly verified Batch 1 attempts. New inputs need their own run configuration. Trigger deduplication is bounded by the Standard execution name retention window. Reconciliation is incremental but changed tables are fully rewritten. Publication across tables is not atomic.
- To pause, set EnablePolling=false on the intake stack. Existing executions need separate review. Retain snapshots through the demonstration. Inventory the demo catalog entries, result objects, logs, queues and versioned objects before any separately approved cleanup. Bronze expires under the storage lifecycle. Never remove the baseline to retry a demo.
