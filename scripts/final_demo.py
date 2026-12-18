"""Publish one verified automatic replay to isolated Athena tables and collect proof.

Usage from the repository root: python -m scripts.final_demo --publish
Optionally add --test-dlq to send one malformed message and one healthy duplicate.
Only AWS CLI v2 is required. No data files, secrets or record IDs are printed.
"""
# 09 / 09 | This is the post-run evidence collector. Start in main(). It reads an already
# successful automatic execution, registers its isolated files, compares them with the original
# Batch 2 baseline and optionally tests the queue. It is separate from the Step Functions
# graph.
import argparse
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote_plus

# The database identifies table metadata. The Athena workgroup controls query execution, scan
# limits and result storage. Evidence is a local summary with account-specific query IDs and
# belongs outside Git.
DB = "chronosledger_dev"
GROUP = "chronosledger-dev"
PROFILE = "my-aws-project"
EVIDENCE = Path("output/final-evidence.json")


def aws(*args):
    # Pass individual arguments directly, without shell quoting or credentials.
    cmd = ["aws", *args, "--profile", PROFILE, "--region", "ap-southeast-2",
           "--no-cli-pager", "--output", "json"]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    # CLI reads usually produce JSON. Some successful writes produce no output, so the fallback
    # gives callers an empty dictionary. A failed CLI command has already raised above.
    return json.loads(result.stdout or "{}")


def require(ok, problem):
    if not ok:
        raise RuntimeError(problem)


def stack(name):
    return aws("cloudformation", "describe-stacks", "--stack-name", GROUP + "-" + name)["Stacks"][0]


# CloudFormation returns a list of output records. next selects the matching value regardless
# of its position. A missing key stops the demo rather than guessing another resource.
def output(stack_info, key):
    return next(x["OutputValue"] for x in stack_info["Outputs"] if x["OutputKey"] == key)


def check_pair(base, run, silver, gold):
    # The two reports must describe the same run and the approved Batch 1 inputs.
    # Chained equality checks all adjacent values. The same dataset can have several physical
    # attempts. Verify both the original Batch 1 pair and the new Silver-to-Gold handoff before
    # exposing results in Athena.
    for key in ("run_id", "batch"):
        require(base[key] == run[key] == silver[key] == gold[key], "Wrong " + key)
    for key in ("base_silver", "base_gold"):
        require(silver[key] == base[key], "Wrong predecessor")
    require(silver["attempt"] == run["silver_attempt"] == gold["silver_attempt"]
            and run["gold_attempt"] == gold["gold_attempt"], "Mismatched attempts")


def report(bucket, path):
    files = aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix",
                "control/" + path + "/verified/").get("Contents", [])
    # Spark writes a directory containing a part file and possibly other metadata. Filter to
    # the single text part. The trailing comma requires exactly one match. The CLI destination
    # - streams that JSON report to stdout without saving a data file.
    key, = [f["Key"] for f in files if f["Key"].endswith(".txt")]
    return aws("s3", "cp", f"s3://{bucket}/{key}", "-", "--only-show-errors")


def query(label, sql, evidence):
    # Workgroup enforces the results location and scan limit. No cached results.
    # Starting a query returns an execution ID before results exist. Poll that ID below. The
    # loop bounds the number of checks, not wall time. If it expires, inspect Athena before
    # resubmitting because the remote query may still be running.
    qid = aws("athena", "start-query-execution", "--work-group", GROUP,
              "--query-execution-context", "Database=" + DB, "--query-string", sql,
              "--result-reuse-configuration", "ResultReuseByAgeConfiguration={Enabled=false}")["QueryExecutionId"]
    for _ in range(60):
        q = aws("athena", "get-query-execution", "--query-execution-id", qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    require(state == "SUCCEEDED", str(q["Status"]))
    stats = q["Statistics"]
    rows = []
    # MSCK repairs change catalog partitions. SELECT results have a header row followed by cell
    # objects. Skip the header, then extract strings or None for SQL NULL. Only small aggregate
    # results come back to this process.
    if q["StatementType"] == "DML":
        data = aws("athena", "get-query-results", "--query-execution-id", qid)["ResultSet"]["Rows"]
        rows = [[cell.get("VarCharValue") for cell in row["Data"]] for row in data[1:]]
    # Save after every completed query. A partial evidence file helps locate the last
    # successful step if a later comparison fails. A complete file should contain all expected
    # checks for the chosen options.
    evidence[label] = dict(sql=sql, query_id=qid, rows=rows, scanned=stats.get("DataScannedInBytes", 0))
    EVIDENCE.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(label, rows, evidence[label]["scanned"], "bytes", flush=True)
    return rows


def publish(bucket, tables, evidence):
    # Copy the known Parquet schema, never the old partition locations.
    # Map table name to its Glue definition once. If a demo name exists, reuse it only when the
    # S3 location agrees. This protects the pinned baseline and catches a short attempt-tag
    # collision.
    existing = {t["Name"]: t for t in aws("glue", "get-tables", "--database-name", DB)["TableList"]}
    for source, (name, path) in tables.items():
        location = f"s3://{bucket}/{path}/"
        if name in existing:
            require(existing[name]["StorageDescriptor"]["Location"] == location,
                    "Table collision. Refusing to repoint " + name)
        else:
            # Quarantine tables expose only rejection reasons, never raw records.
            schema = existing[source] if source in existing else None
            require(schema or source.startswith("reject_"), "Missing baseline table " + source)
            desc = schema["StorageDescriptor"] if schema else {}
            # The external table points at existing Parquet objects. Copy column definitions
            # and partition key types separately. For quarantine the single error_reason column
            # is enough to audit causes without querying raw rejected values.
            table = dict(Name=name, TableType="EXTERNAL_TABLE",
                         Parameters={"classification": "parquet", "EXTERNAL": "TRUE"},
                         PartitionKeys=schema.get("PartitionKeys", []) if schema else [],
                         StorageDescriptor=dict(
                             Location=location,
                             Columns=desc.get("Columns", [{"Name": "error_reason", "Type": "string"}]),
                             InputFormat="org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                             OutputFormat="org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                             SerdeInfo={"SerializationLibrary":
                                        "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"}))
            aws("glue", "create-table", "--database-name", DB, "--table-input", json.dumps(table))
        # Partition key definitions describe the layout. MSCK discovers concrete year/month
        # folders under this attempt. Flat quarantine and transition directories need no
        # partition discovery.
        if existing.get(source, {}).get("PartitionKeys"):
            query("repair_" + source, f"MSCK REPAIR TABLE {DB}.{name}", evidence)


def compare_sql(old, new):
    # EXCEPT ALL preserves duplicate multiplicity. Test both directions.
    # Example: if the baseline contains A twice and replay contains A once, ordinary EXCEPT
    # could report zero. EXCEPT ALL leaves one copy. The reverse check catches additions. UNION
    # ALL keeps both directions so missing and extra rows cannot cancel.
    return f"""SELECT count(*) AS differences FROM (
        (SELECT * FROM {old} EXCEPT ALL SELECT * FROM {new})
        UNION ALL
        (SELECT * FROM {new} EXCEPT ALL SELECT * FROM {old})
    ) AS changes"""


def queue_test(intake, bucket, run, execution, evidence):
    # This optional test sends two live messages. Require the configured run and inspect the
    # source and dead-letter queues first. Approximate counts are a precaution, so avoid
    # concurrent uploads. The test intentionally leaves one failed message for inspection.
    params = {x["ParameterKey"]: x["ParameterValue"] for x in intake["Parameters"]}
    require(params["EnablePolling"] == "true" and params["AutoRunId"] == run, "Check polling/run")
    url = aws("sqs", "get-queue-url", "--queue-name", params["BronzeQueueArn"].split(":")[-1])["QueueUrl"]
    def attributes(queue):
        return aws("sqs", "get-queue-attributes", "--queue-url", queue, "--attribute-names", "All")["Attributes"]
    attrs = attributes(url)
    dlq = json.loads(attrs["RedrivePolicy"])["deadLetterTargetArn"]
    dead = aws("sqs", "get-queue-url", "--queue-name", dlq.split(":")[-1])["QueueUrl"]
    for queue in (attrs, attributes(dead)):
        require(all(int(queue["ApproximateNumberOfMessages" + tail]) == 0
                    for tail in ("", "NotVisible", "Delayed")), "Queue busy. Inspect before testing.")
    # An invalid envelope fails before Glue. A fresh valid duplicate should be acknowledged.
    # Build the inner S3 notification only. The Lambda event source mapping supplies the outer
    # SQS envelope. quote_plus encodes the object key as S3 would. The fresh timestamp passes
    # the cutoff while the old run ID exercises execution-name deduplication.
    event = {"eventName": "ObjectCreated:Put", "eventSource": "aws:s3",
             "eventTime": datetime.now(timezone.utc).isoformat(),
             "s3": {"bucket": {"name": bucket}, "object": {
                 "key": quote_plus(f"bronze/batch2/run={run}/manifest.json", safe="/")}}}
    start = str(int(time.time() * 1000))
    # The empty Records list must fail before Glue. The second message references a completed
    # workflow and should log already_exists. Never rely on these two deliveries arriving in
    # order.
    for body in ({"Records": []}, {"Records": [event]}):
        aws("sqs", "send-message", "--queue-url", url, "--message-body", json.dumps(body))
    print("Two messages sent. Allow about 30-45 minutes for redrive. Do not resend.", flush=True)
    # Redrive happens asynchronously after repeated failed receives. Wait between observations
    # without receiving queue bodies. Correlating DLQ depth and logs is meaningful on an
    # isolated queue. It does not inspect the failed message itself.
    for _ in range(48):
        time.sleep(60)
        if int(attributes(dead)["ApproximateNumberOfMessages"]) == 1:
            break
    else:
        raise RuntimeError("DLQ not confirmed. Inspect before retrying.")
    log = aws("logs", "filter-log-events", "--log-group-name", output(intake, "LogGroup"),
              "--start-time", start)["events"]
    require(any("already_exists" in e["message"] for e in log), "Duplicate acknowledgement missing")
    require(any("Empty S3 notification" in e["message"] for e in log), "Malformed event error missing")
    require(aws("stepfunctions", "describe-execution", "--execution-arn", execution)["status"]
            == "SUCCEEDED", "Unexpected execution status")
    evidence["queue"] = {"dlq_visible": 1, "duplicate_acknowledged": True}
    EVIDENCE.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print("DLQ and duplicate handoff confirmed. No messages removed by this script.")


def main():
    global PROFILE
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default=PROFILE)
    parser.add_argument("--publish", required=True, action="store_true")
    parser.add_argument("--test-dlq", action="store_true")
    args = parser.parse_args()
    PROFILE = args.profile
    identity = aws("sts", "get-caller-identity")
    require(not identity["Arn"].endswith(":root"), "Use a non-root project profile")
    # This private file contains pointers to the verified Batch 1 pair. Reconstruct the
    # deterministic execution ARN from the state machine and run ID. describe-execution is a
    # lookup, so this path never launches a replay itself.
    base = json.loads(Path("output/workflow-batch2.json").read_text(encoding="utf-8-sig"))
    bucket = output(stack("storage"), "DataBucketName")
    machine = output(stack("workflow"), "StateMachineArn")
    require(machine.split(":")[4] == identity["Account"] and base["batch"] == "batch2"
            and re.fullmatch("[0-9a-f]{32}", base["run_id"]), "Unexpected account or batch")
    execution = machine.replace(":stateMachine:", ":execution:") + ":auto-batch2-" + base["run_id"]
    job = aws("stepfunctions", "describe-execution", "--execution-arn", execution)
    require(job["status"] == "SUCCEEDED", "Automatic Batch 2 must succeed first")
    # The CLI response is already decoded, but Step Functions stores output as a JSON string
    # inside that response. Decode that second layer to access both successful attempt IDs.
    run = json.loads(job["output"])
    for key in ("silver_attempt", "gold_attempt"):
        require(re.fullmatch("jr_[a-f0-9]{64}", run[key]), "Invalid attempt")
    rid = base["run_id"]
    s = f"batch2/run={rid}/attempt={run['silver_attempt']}"
    g = f"batch2/run={rid}/attempt={run['gold_attempt']}"
    silver, gold = report(bucket, "silver/" + s), report(bucket, "gold/" + g)
    check_pair(base, run, silver, gold)
    # Drop the jr_ prefix and use 12 hex characters for readable demo table names. Always build
    # paths with full IDs. Silver and quarantine use the Silver attempt. Gold facts, KPIs and
    # transitions use the Gold attempt.
    tag = run["gold_attempt"][3:15]
    paths = {"silver_order_payments_b2": f"silver/{s}/order_payments",
             "fact_order_reconciliation_b2": f"gold/{g}/fact_order_reconciliation",
             "agg_state_monthly_kpis_b2": f"gold/{g}/agg_state_monthly_kpis",
             "order_transitions_b2": f"control/gold/{g}/transitions"}
    paths.update({"reject_" + t: f"quarantine/{s}/{t}" for t in ("orders", "order_items", "order_payments")})
    tables = {k: (f"demo_{tag}_{k}", path) for k, path in paths.items()}
    evidence = {"attempt_tag": tag}
    publish(bucket, tables, evidence)
    # Unpack the mapping as baseline name and (demo name, S3 path). For rejected rows compare
    # reason counts with the Silver marker. For clean tables demand exactly one result cell
    # containing the string zero.
    for old, (new, _) in tables.items():
        if old.startswith("reject_"):
            reasons = query(old, f"SELECT error_reason, count(*) FROM {new} GROUP BY error_reason", evidence)
            require(sum(int(row[1]) for row in reasons) == silver["tables"][old[7:]]["rejected"]
                    and all(row[0] for row in reasons), "Quarantine mismatch")
        else:
            require(query(old, compare_sql(old, new), evidence) == [["0"]], "Replay differs from " + old)
    fact = tables["fact_order_reconciliation_b2"][0]
    # Keep all projected columns identical across the two queries. Only the predicate on the
    # actual partition keys changes. Comparing scanned bytes measures pruning. It does not
    # measure the bill, which may include a minimum charge per query.
    sql = f"SELECT count(*), sum(expected_total), sum(paid_total) FROM {fact}"
    full = query("all_months", sql, evidence)
    month = query("one_month", sql + " WHERE purchase_year='2017' AND purchase_month='11'", evidence)
    # These three values should agree with the Gold marker. The separate EXCEPT ALL checks
    # above catch row substitutions that happen to leave the total number of orders and money
    # unchanged.
    require(full == [[str(gold["fact_rows"]), gold["gmv"], gold["paid"]]], "Financial mismatch")
    total, part = [evidence[k]["scanned"] for k in ("all_months", "one_month")]
    require(int(month[0][0]) > 0 and 0 < part < total, "Pruning unproven")
    print("Replay matches. Scan reduction %.2f%%" % (100 * (1 - part / total)))
    if args.test_dlq:
        queue_test(stack("intake"), bucket, rid, execution, evidence)


if __name__ == "__main__":
    main()
