"""Preview locally, check the storage stack, or explicitly upload one Bronze batch."""

# 03 / 09 | Bridge the local generator and S3 Bronze. Read main() first. Preview builds the
# upload plan without credentials. Check inspects AWS storage. Upload does both and then writes
# objects, which may start the paid pipeline when polling is enabled.
import argparse
import csv
import json
import subprocess
from pathlib import Path
from uuid import UUID

# Start with python -m scripts.upload_batches preview --run RUN_ID --batch batch1.
# For live actions, pass --profile with your own local AWS profile name.
ROOT = Path(__file__).resolve().parents[1] / "data/generated"
STACK = "chronosledger-dev-storage"


def plan(folder):
    # For data/generated/R/batch2, folder.name is batch2 and folder.parent.name is R. The
    # manifest must agree with both. This catches a file copied into the wrong delivery.
    batch = folder.name
    run = folder.parent.name
    manifest = folder / "manifest.json"
    info = json.loads(manifest.read_text(encoding="utf-8"))
    names = {"orders.csv", "order_items.csv", "order_payments.csv"}
    if batch == "batch1":
        names.add("customers.csv")
    # Comparing sets ignores filename order but rejects missing or unexpected declared tables.
    # Batch 2 reuses customers from Batch 1. Only the expected paths enter the upload plan.
    if (info["logical_batch_id"] != batch or info["run_id"] != run
            or info["schema_version"] != 1 or set(info["files"]) != names):
        raise ValueError("Unexpected manifest or file list")
    paths = [folder / name for name in sorted(names)]
    for path in paths:
        with path.open(encoding="utf-8", newline="") as stream:
            # Stream one logical CSV record at a time, including quoted fields containing
            # newlines. The generator expression adds one per record and subtracts the header.
            # This checks completeness, leaving business validation to Silver.
            rows = sum(1 for _ in csv.reader(stream, strict=True)) - 1
        if rows != info["files"][path.name]:
            raise ValueError(f"Row count mismatch for {path.name}")
    # The manifest signals readiness, so append it after every CSV has passed checks.
    # Each tuple pairs a local Path with an S3 object key. The run= prefix groups related
    # objects. The last tuple is the trigger signal. SQS delivery order can still differ from
    # upload order.
    return [(path, f"bronze/{batch}/run={run}/{path.name}") for path in paths + [manifest]]


def aws(profile, *args):
    # Pass arguments separately so spaces in Windows paths stay intact.
    # *args collects variable arguments in the function signature and expands them in the list.
    # The AWS CLI resolves the profile. check=True raises on a nonzero exit, so a failed
    # request cannot silently fall through to the next file.
    command = ["aws", *args, "--profile", profile, "--region", "ap-southeast-2",
               "--output", "json", "--no-cli-pager"]
    try:
        result = subprocess.run(command, check=True, stdout=subprocess.PIPE)
    except FileNotFoundError:
        raise SystemExit("Install AWS CLI v2 and check that aws is on PATH.") from None
    return json.loads(result.stdout)


def check(profile):
    stacks = aws(profile, "cloudformation", "describe-stacks", "--stack-name", STACK)["Stacks"]
    stack = stacks[0]
    if stack["StackStatus"] not in ("CREATE_COMPLETE", "UPDATE_COMPLETE"):
        raise ValueError("Storage stack is not ready")
    # Each AWS account gets its own generated bucket name from infra/storage.json.
    # CloudFormation returns a list of key/value objects. Indexing it by OutputKey avoids
    # relying on list order or hardcoding the physical bucket name.
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    bucket = outputs["DataBucketName"]
    # Field five of the stack ARN identifies the account that must own the bucket.
    target = ["--bucket", bucket, "--expected-bucket-owner", stack["StackId"].split(":")[4]]
    blocks = aws(profile, "s3api", "get-public-access-block", *target)["PublicAccessBlockConfiguration"]
    if len(blocks) != 4 or not all(blocks.values()):
        raise ValueError("Review S3 Block Public Access")
    encryption = aws(profile, "s3api", "get-bucket-encryption", *target)
    rules = encryption["ServerSideEncryptionConfiguration"]["Rules"]
    if rules[0]["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] != "AES256":
        raise ValueError("Expected SSE-S3 encryption")
    lifecycle = aws(profile, "s3api", "get-bucket-lifecycle-configuration", *target)["Rules"]
    # any accepts the lifecycle configuration if at least one enabled rule meets all
    # conditions. Nested get calls accommodate both filter layouts. This check does not modify
    # the policy.
    if not any(r["Status"] == "Enabled" and r.get("Expiration", {}).get("Days") == 30
               and r.get("Filter", {}).get("Prefix", r.get("Prefix")) == "bronze/"
               for r in lifecycle):
        raise ValueError("Expected 30-day Bronze lifecycle rule")
    print(bucket, "public access blocked, SSE-S3, 30-day Bronze expiry")
    return target


def upload(profile, target, files):
    for path, key in files:
        # Only create new objects. Stop before the manifest if a CSV fails.
        # If-None-Match * asks S3 to reject an existing key. A failed midway upload may leave
        # earlier CSVs behind. Inspect the prefix before retrying because this loop has no
        # automatic resume.
        aws(profile, "s3api", "put-object", *target, "--key", key,
            "--body", str(path), "--if-none-match", "*")
        print("Uploaded", key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["preview", "check", "upload"])
    parser.add_argument("--profile", default="my-aws-project")
    parser.add_argument("--run", type=UUID)
    parser.add_argument("--batch", choices=["batch1", "batch2"])
    args = parser.parse_args()
    if args.action == "check":
        check(args.profile)
        return
    if not args.run or not args.batch:
        parser.error("Specify --run and --batch")
    # argparse converts --run to a UUID. Its .hex form matches the generator and the
    # 32-character path pattern in infra/intake.yaml. Preview and upload use the same ordered
    # list.
    files = plan(ROOT / args.run.hex / args.batch)
    for path, key in files:
        print(key, path.stat().st_size, "bytes")
    # Preview deliberately stops here without creating an AWS session.
    if args.action == "upload":
        target = check(args.profile)
        upload(args.profile, target, files)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        # The CLI already printed its diagnostic to stderr.
        raise SystemExit(error.returncode) from None
