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

Only the bucket is defined. Later uploads and processing will create keys under `bronze/`, `quarantine/`, `silver/`, `gold/` and `_control/`. No empty folders are required. Queue, processors, permissions and query resources are future milestones.

## Cleanup

Deleting the stack or replacing the bucket retains the bucket and its contents. The Bronze lifecycle remains active. Inventory retained resources and template objects for separately approved cleanup. Do not delete a shared template bucket.
