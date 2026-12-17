# Cloud lab 1 · S3 storage

Each learner uses their own AWS account, profile and stack. The offline preview in the [README](../README.md) needs none of them. For cloud use, sign in with your own AWS CLI profile and confirm your account and budget. Never share credentials. For a new account setup, complete **Review** and **Verify after approved creation** below before running the check.

## Check the deployed bucket

Live commands use AWS CLI v2. Check `aws --version` and `aws configure list-profiles` in your terminal. Replace YOUR_PROFILE with your profile name. Python checks the local batch and runs the CLI for each object, using `aws s3api put-object --if-none-match "*"` to prevent overwrites. The offline preview requires only Python's standard library.

Run from the project root in PowerShell after installing requirements. Replace RUN_ID with the generated folder name.

```powershell
.\.venv\Scripts\python.exe -m scripts.upload_batches preview --run RUN_ID --batch batch1
.\.venv\Scripts\python.exe -m scripts.upload_batches check --profile YOUR_PROFILE
```

Preview checks local CSV record counts and prints keys without AWS access. Check uses the my-aws-project profile in Sydney unless another profile is explicitly selected with --profile. It reads the storage stack output, bucket public access settings, encryption and lifecycle. Confirm the printed name against the S3 console. Check tags and region under Properties. Read access does not prove write access.

After approval, the upload action takes the same run and batch arguments as preview. It sends one batch, CSVs first and manifest last, using conditional writes. Wait for processing and verification before batch2. A failed transfer can leave partial objects. Inspect the prefix before recovery. Use a fresh generated run for a replay. Objects uploaded before event wiring need a fresh upload for the event demonstration.

## Review

1. Confirm the intended non-root learning account, available budget and Sydney region (ap-southeast-2). Leave existing masterclass resources alone.
2. Open CloudFormation, Stacks, Create stack, With new resources (standard). Use an existing template. Review [storage.json](../infra/storage.json) before uploading. The console stores the uploaded template in S3 and may create a template bucket.
3. With approval, upload the JSON file and name the stack `chronosledger-dev-storage`. Review the proposed resources before submitting. No custom IAM role or access keys are defined by this template.

The stack requests one private general purpose bucket. AWS generates its name. Public access is blocked, ACLs disabled and default encryption uses S3-managed keys. Objects under `bronze/` expire after 30 days. Review retention before uploading anything. Storage and requests may incur [S3 charges](https://aws.amazon.com/s3/pricing/).

## Verify after approved creation

Wait for CREATE_COMPLETE. In Outputs find DataBucketName. Inspect that bucket's region, Permissions, default encryption, tags and Management lifecycle rule. If creation fails, capture the first CREATE_FAILED event with identifiers redacted. Check for retained resources before retrying.

Leave BronzeQueueArn blank at initial creation. No empty folders are required.

## Cloud lab 2 · Connect S3 before uploading Batch 1

1. In the same account and Sydney region, create stack `chronosledger-dev-messaging` using [messaging.json](../infra/messaging.json). Set DataBucketName to the existing storage stack output. Review two standard queues and one policy. The policy allows S3 sends only from this account and bucket.
2. After CREATE_COMPLETE, copy BronzeQueueArn. Update the **existing** storage stack using the revised [storage.json](../infra/storage.json) and that ARN. Check for a bucket modification without replacement. Stop on any unexpected change. This template owns the notification configuration. Review existing rules before updating.
3. Wait for UPDATE_COMPLETE and confirm the bronze/ object-created rule targets the expected queue. Allow for propagation. S3 can send a test event. Do not poll messages manually because receives count toward dead-letter routing.
4. With budget and upload approval, run the following from the repo root using your own run ID and profile. Check for four CSVs and the manifest, plus queue activity. Event delivery can be duplicated or out of order.

```powershell
.\.venv\Scripts\python.exe -m scripts.upload_batches upload --run RUN_ID --batch batch1 --profile YOUR_PROFILE
```

The main queue holds messages for seven days. Process them before expiry or use a fresh run for the demo. The DLQ retains messages for 14 days. Revisit the 360-second visibility timeout when configuring Lambda. Wait for successful Batch 1 processing before Batch 2. Storage and requests may incur [S3](https://aws.amazon.com/s3/pricing/) and [SQS charges](https://aws.amazon.com/sqs/pricing/).

To disconnect, review a storage stack update clearing BronzeQueueArn. Preserve pending messages and require separate approval before deleting any queue or stack.

## Lambda intake

Use the same development account in Sydney. Review the budget for S3 requests, Lambda execution and CloudWatch logs. The template pins an [AWS SDK for pandas layer](https://aws-sdk-pandas.readthedocs.io/en/stable/layers.html) for Python 3.13 x86_64 in Sydney. Select the matching public ARN if deploying elsewhere. No Windows dependencies are uploaded.

1. In CloudFormation select the existing `chronosledger-dev-intake` stack → Update → Replace current template → Upload [intake.yaml](../infra/intake.yaml). First-time users can create this stack with the same template.
2. Keep BronzeQueueArn from messaging and DataBucketName from storage. **EnablePolling must remain false.** Review the IAM role, which adds listing of Batch 1 run prefixes and read access to their manifests. No CSV reads or writes. Keep rollback enabled. Acknowledge IAM creation and submit after review. Check the stack completed and the SQS trigger remains disabled.
3. In Lambda → Test create a private event using [sqs_event.json](../examples/sqs_event.json). Replace REPLACE_BUCKET with your bucket. The example CSV event should return waiting for a nonexistent run. For a real test, replace the 32-character sample ID with the uploaded run ID. Keep %3D and the escaped JSON intact. Either orders.csv or manifest.json can trigger the same readiness check.
4. Check runs[0] for ready, the matching run ID and the expected row total. Inspect the log group in stack Outputs. A direct test reads S3 and bypasses the queue. If an update fails, verify rollback and check stack Events. To revert a successful update, restore the previous known-good template and leave polling off.

### How readiness works

CloudFormation packages the Python under ZipFile as index.py. The handler unpacks one SQS message and parses its JSON body. Each inner S3 notification identifies a run. Multiple records for the same run share a single check per invocation.

- A CSV before its manifest returns waiting. A later manifest notification checks the run again.
- Once the manifest arrives, verify schema version 1, batch1, matching run ID, four exact filenames and positive integer counts. Compare those names with nonempty objects in this run. Empty manifests, missing promised files, denied reads and malformed input fail the invocation.
- Ready means files are present. Glue must still validate contents and row counts. Multiple invocations can report ready for the same run. A durable, duplicate-safe handoff must precede live polling because [Lambda removes successful messages](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html). Monitor seven-day queue retention. Hold Batch 2.

## Step Functions · manual readiness workflow

In Sydney, create a **new** CloudFormation stack named `chronosledger-dev-workflow` using [workflow.json](../infra/workflow.json). Copy **FunctionName** from the existing intake stack Outputs into **IntakeFunctionName**. Use the physical name without an ARN. Keep rollback enabled. Review the new role, which grants Step Functions permission to invoke just this Lambda. The existing Lambda role handles S3. Review costs for Standard state transitions, Lambda, S3 and logs before acknowledging IAM creation and submitting.

After CREATE_COMPLETE, locate the StateMachineArn from Outputs in Step Functions. Choose Start execution and paste the same private SQS-shaped event used in the Lambda test. Use synthetic notification metadata only. Execution history stores input and output. Avoid customer rows and credentials.

1. Open CheckBatch1 in the execution graph. A direct Lambda ARN returns the handler JSON. RouteResult reads `$.runs[0].status` like a SQL CASE expression. A single ready run goes to InputsReady. Confirm run_id and expected_rows against the manifest.
2. A CSV event for an unused run goes to AwaitManifest. Both branches end successfully because the check finished. Neither starts ETL or waits in a loop.
3. To inspect a controlled failure, start a separate execution with the same event but change the filename to unknown.csv. Lambda rejects it before reading S3. Inspect the failed task. Only transient Lambda service errors get up to two retries. A malformed or multi-run result takes UnexpectedResult.

The workflow runs only on manual starts. Keep SQS polling disabled. Do not wire this workflow back to a handler that starts it. Before automation, separate the starter from the checker, deduplicate by immutable run identity and plan downstream failure recovery. To stop testing, stop starting executions. Check running executions and inventory resources before any separately approved cleanup.

## Cleanup

Deleting the stack or replacing the bucket retains the bucket and its contents. The Bronze lifecycle remains active. Inventory retained resources and template objects for separately approved cleanup. Do not delete a shared template bucket.
