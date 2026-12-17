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

Use the same development account and Region as both stacks. Check your budget first. Template storage, [Lambda invocations](https://aws.amazon.com/lambda/pricing/), [logs](https://aws.amazon.com/cloudwatch/pricing/) and SQS polling when enabled can incur charges.

1. Copy BronzeQueueArn from the messaging stack Outputs and DataBucketName from storage Outputs. Use the main queue ARN.
2. In CloudFormation choose Create stack → With new resources (standard) → Choose an existing template → Upload a template file. Select [intake.yaml](../infra/intake.yaml).
3. Name it `chronosledger-dev-intake`. Paste both outputs and keep EnablePolling set to **false**. Keep normal rollback enabled. Review the Lambda role. It can receive and delete messages and read attributes on one queue, plus write to one log group with seven-day retention. No S3 reads are needed.
4. If permissions and costs fit, acknowledge IAM resource creation and submit. Wait for CREATE_COMPLETE. Open the function named in Outputs in Lambda → Configuration → Triggers. Confirm one disabled SQS trigger with batch size 1. Skip Add trigger.
5. In Lambda → Test create a private event named BronzeSample. Paste [sqs_event.json](../examples/sqs_event.json), replacing REPLACE_BUCKET in the console with your bucket name. Choose Test. Expect `observed` and a key ending in `run=0123456789abcdef0123456789abcdef/orders.csv`. Check the log group from Outputs. A direct test bypasses SQS and does not prove live delivery.

CloudFormation packages the Python under ZipFile as index.py. Lambda calls index.handler. The comma in `message, = event["Records"]` unpacks exactly one SQS message. json.loads parses its body into an S3 event. The inner Records describe objects. unquote_plus decodes %3D into an equals sign. S3 setup checks have no object key and take a separate path.

**Leave polling disabled for this lab.** [Lambda deletes successfully handled messages](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html). This version only logs arrivals. Plan for duplicates, out-of-order manifests and queue expiry. Hold Batch 2. The 360-second visibility timeout exceeds [six times the 30-second function timeout](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html).

After testing a durable handoff to downstream processing, review a stack update using the current template with EnablePolling=true. Verify the trigger, logs, handoff, queue depth and DLQ. To stop polling, update back to false and verify Disabled. In-flight work may finish. This cannot restore acknowledged messages. Preserve Bronze objects for replay.

## Live delivery lab (Phase 7.5)

Use a separate lab to exercise the real trigger while the development queue holds Batch 1. This is optional infrastructure. It incurs storage, request, polling, Lambda and logging charges. Confirm the account, Region and budget before creation. Keep the development mapping disabled. Its messages still expire after seven days.

In CloudFormation repeat the console steps above with these **new** stack names. Wait for each operation to complete. Never mix development and lab outputs.

1. Create `chronosledger-lab-storage` from [storage.json](../infra/storage.json) with BronzeQueueArn blank.
2. Create `chronosledger-lab-messaging` from [messaging.json](../infra/messaging.json) with the **lab** DataBucketName.
3. Update **lab storage** using its current template and the **lab** BronzeQueueArn. Verify the notification target before proceeding.
4. Create `chronosledger-lab-intake` from [intake.yaml](../infra/intake.yaml) using both lab outputs. Only for this disposable lab, set EnablePolling to true after verifying the queue ARN. Review IAM and confirm the mapping is enabled. An S3 setup event may appear first.
5. In the lab bucket upload [orders.csv](../examples/orders.csv) to `bronze/batch1/run=11111111111111111111111111111111/orders.csv`. The one-column fixture tests notification delivery only. Look for the exact key and observed in the lab LogGroup. Check the source and dead-letter queue counts without polling messages manually.
6. After confirming healthy delivery, deliberately upload the same file under `bronze/lab-invalid/orders.csv` in the lab bucket. This passes the S3 prefix filter but fails the Lambda path check. Look for repeated Unexpected Bronze key errors. With 360 seconds of visibility per attempt and maxReceiveCount 5, allow around 30 minutes or longer for the lab DLQ count to rise. Verify a healthy upload with a fresh run of 32 twos still reaches the log.

Stop lab polling by updating lab intake with EnablePolling=false and verify Disabled. Inventory resources before separately approved cleanup. Storage retains the bucket even if the stack is deleted. Do not purge queues or replay lab failures into development.

## Cleanup

Deleting the stack or replacing the bucket retains the bucket and its contents. The Bronze lifecycle remains active. Inventory retained resources and template objects for separately approved cleanup. Do not delete a shared template bucket.
