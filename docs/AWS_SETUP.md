# Cloud lab 1 · S3 storage

Status at authoring: prepared locally, deployment pending. The learner runs AWS operations and reviews each stage before continuing.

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
