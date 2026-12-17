# One Silver job and one Gold job for both batches

Use the Sydney development account. Test the Standard workflow manually with polling disabled before enabling the optional SQS trigger below. Leave the legacy combined Batch 2 job and its historical attempts alone.

## Update in place

1. Check that the original intake, Silver, Gold and workflow stacks have completed and no execution is active. Both batches must belong to the same generated run. Existing users with the four Batch 2 objects already present should skip uploading Bronze. First-time users should upload Batch 1 using [the AWS setup guide](AWS_SETUP.md), keep its manifest run ID, and upload Batch 2 only after a verified Batch 1 Gold run.
2. From the project root in PowerShell run `./scripts/stage_pipeline.ps1`. The [script](../scripts/stage_pipeline.ps1) uploads only schemas.py, silver.py and gold.py to scripts/pipeline-v2/. It accepts identical files on retry and refuses to overwrite existing objects. For a different CLI profile pass -ProfileName YOUR_PROFILE.
3. Open CloudFormation → Stacks. Select each existing stack below, choose Update → Replace current template → Upload a template file. Keep existing parameter values. Review IAM changes and the change set. Expect updates in place, with no job replacement. Keep rollback enabled. Wait for UPDATE_COMPLETE after each stack before continuing.

| Stack | File | Verify |
| --- | --- | --- |
| chronosledger-dev-intake | [intake.yaml](../infra/intake.yaml) | Existing queue and bucket, EnablePolling false. Lambda can inspect both manifests. |
| chronosledger-dev-glue | [glue.yaml](../infra/glue.yaml) | Silver job still named chronosledger-dev-glue-batch1. Keep the paired RunId. |
| chronosledger-dev-gold | [gold.yaml](../infra/gold.yaml) | Gold job still named chronosledger-dev-gold-batch1. Keep AttemptId as the manual Batch 1 default. |
| chronosledger-dev-workflow | [workflow.json](../infra/workflow.json) | Keep IntakeFunctionName and check the two new job name defaults against the Glue stacks' JobName outputs. |

For a fresh account create the stacks instead. The Gold stack uses the first successful Silver attempt as its manual default. Run Silver once with --MODE=silver if there is no existing attempt yet.

## Start one execution

Open Step Functions → State machines and select the existing workflow named in the workflow stack's StateMachineArn output. Start execution with one of these inputs. Replace placeholders with the corresponding identifiers in your private workspace. Do not paste records or credentials. The previous SQS console event format stays in preview mode.

```json
{"batch":"batch1","run_id":"YOUR_32_HEX_RUN_ID"}
```

```json
{
  "batch":"batch2",
  "run_id":"YOUR_32_HEX_RUN_ID",
  "base_silver":"VERIFIED_BATCH1_SILVER_JOB_RUN_ID",
  "base_gold":"MATCHING_BATCH1_GOLD_JOB_RUN_ID"
}
```

The second input can use an existing verified pair. To chain from a new Batch 1 execution, copy its silver_attempt and gold_attempt into base_silver and base_gold. Never use the old combined Batch 2 attempt as a predecessor. Both jobs compare the checked run with the stack's fixed RunId.

## Follow the data

- CheckReadiness invokes Lambda. Missing manifest returns waiting without starting Glue. Malformed manifests fail. A legacy preview does not start ETL.
- RunSilver uses glue:startJobRun.sync and waits for a successful job. Batch 1 writes four tables. Batch 2 verifies the predecessor reports, validates incoming rows, merges payments and stores the affected order IDs. The verified report is written last.
- The workflow extracts the successful Silver run ID and passes it to RunGold as --SILVER_ATTEMPT. That argument is a default in the Gold template, so the per-run value wins. The bucket and paired run remain fixed. The jobs share no Spark memory.
- RunGold checks the Silver marker and counts. Batch 2 uses its persisted affected IDs to recalculate complete order totals and touched state-month groups. Successful execution output includes both new job attempt IDs. Check SILVER_VERIFIED and GOLD_VERIFIED in the Glue output logs.
- Look under control/silver/BATCH/run=RUN/attempt=SILVER/verified/ and control/gold/BATCH/run=RUN/attempt=GOLD/verified/. Batch 2 transitions live beside the Gold report. A successful workflow produces verified Parquet snapshots. Existing Athena partitions stay pinned until a separate catalog update. Never query across attempts.

## Cost, failures and rollback

Each task uses two G.1X workers, zero Glue retries and a 15-minute job timeout. At USD 0.44 per DPU-hour, five billed minutes per job is about USD 0.147 combined. Step Functions transitions, Lambda, S3 and logs are additional. Only throttling and concurrent-run errors have bounded Glue task retries. Monitor attempts before restarting a failed execution. A failed task routes to a named Fail state. Inspect the task error and Glue logs. Stop active runs separately if necessary.

For a failed Gold job after verified Silver, rerun only Gold through Glue Run with parameters, setting --BATCH, --CHECKED_RUN and --SILVER_ATTEMPT to the failed workflow's batch, paired run ID and successful Silver attempt. Check the new Gold report. A new workflow execution creates new isolated attempts and incurs fresh charges. This is not a cross-table transaction or an automatic deduplication of workflow starts.

For rollback stop starting executions. Restore previous stack templates in reverse order using the pre-refactor Git revision 85fed42 and the original scripts. Keep existing S3 snapshots. Require separate inventory and approval for resource cleanup.

## Enable automatic starts for a verified pair

This lab handles one configured run at a time. Upload CSVs first and the manifest last. S3 sends Bronze object notifications to SQS. The existing intake Lambda starts the Standard workflow for a new manifest. The workflow then calls the same Lambda with a direct batch request to check readiness. That branch never starts another workflow.

1. Check queue depth, the existing workflow and successful Batch 1 reports. Choose a UTC cutoff after the last manually handled upload and before any new uploads. Review outstanding work first. Enabling polling acknowledges historical notifications through that cutoff, CSVs and S3 setup checks. Acknowledged messages cannot be restored by stack rollback.
2. Update only the existing intake stack with [intake.yaml](../infra/intake.yaml). Keep the bucket, queue and EnablePolling=false. Set WorkflowName to the physical name from StateMachineArn, AutoRunId to the paired run ID, StartAfterUtc to a timestamp such as `2026-01-01T00:00:00Z` adjusted to your cutover, and BaseSilver and BaseGold to the verified Batch 1 job run IDs.
3. Verify UPDATE_COMPLETE and the Lambda settings. Update the stack again using the current template and change only EnablePolling to true. Review the new StartExecution permission on the one workflow. Confirm the mapping is Enabled, monitor intake logs, queue depth and DLQ. Revert EnablePolling to false to stop new deliveries. Check already started workflows separately.
4. A fresh manifest notification after the cutoff can incur both Glue jobs. Expect an execution named `auto-batch2-<run_id>` for Batch 2. Do not overwrite immutable objects just to test. A controlled test can send a new S3-shaped message to the project queue referring to an existing verified input. Review costs before starting it.

The name is stable per batch and run. Standard Step Functions accepts identical in-flight starts and reserves closed names for 90 days. The Lambda acknowledges an existing execution even if it failed. Investigate and recover downstream failures in Step Functions. Other start errors propagate for SQS retry and eventual DLQ routing. A manual execution with a different name is independent. This protects against duplicate automatic starts within the name window, without guaranteeing exactly-once delivery.

Batch 2 always uses the configured Batch 1 pair. After a new Batch 1 execution, review its reports and update BaseSilver and BaseGold before delivering Batch 2. Simultaneous first-time batch arrivals are outside this lab.
