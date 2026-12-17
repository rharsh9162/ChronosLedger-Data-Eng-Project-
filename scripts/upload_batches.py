"""Preview locally, check the storage stack, or explicitly upload one Bronze batch."""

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
    batch = folder.name
    run = folder.parent.name
    manifest = folder / "manifest.json"
    info = json.loads(manifest.read_text(encoding="utf-8"))
    names = {"orders.csv", "order_items.csv", "order_payments.csv"}
    if batch == "batch1":
        names.add("customers.csv")
    if (info["logical_batch_id"] != batch or info["run_id"] != run
            or info["schema_version"] != 1 or set(info["files"]) != names):
        raise ValueError("Unexpected manifest or file list")
    paths = [folder / name for name in sorted(names)]
    for path in paths:
        with path.open(encoding="utf-8", newline="") as stream:
            rows = sum(1 for _ in csv.reader(stream, strict=True)) - 1
        if rows != info["files"][path.name]:
            raise ValueError(f"Row count mismatch for {path.name}")
    # The manifest signals readiness, so append it after every CSV has passed checks.
    return [(path, f"bronze/{batch}/run={run}/{path.name}") for path in paths + [manifest]]


def aws(profile, *args):
    # Pass arguments separately so spaces in Windows paths stay intact.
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
    if not any(r["Status"] == "Enabled" and r.get("Expiration", {}).get("Days") == 30
               and r.get("Filter", {}).get("Prefix", r.get("Prefix")) == "bronze/"
               for r in lifecycle):
        raise ValueError("Expected 30-day Bronze lifecycle rule")
    print(bucket, "public access blocked, SSE-S3, 30-day Bronze expiry")
    return target


def upload(profile, target, files):
    for path, key in files:
        # Only create new objects. Stop before the manifest if a CSV fails.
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
