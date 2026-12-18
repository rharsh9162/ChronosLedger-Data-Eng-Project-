"""Publish one verified automatic replay to isolated Athena tables and collect proof.

Usage from the repository root: python -m scripts.final_demo --publish
Optionally add --test-dlq to send one malformed message and one healthy duplicate.
Only AWS CLI v2 is required. No data files, secrets or record IDs are printed.
"""
import argparse
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote_plus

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
    return json.loads(result.stdout or "{}")


def require(ok, problem):
    if not ok:
        raise RuntimeError(problem)


def stack(name):
    return aws("cloudformation", "describe-stacks", "--stack-name", GROUP + "-" + name)["Stacks"][0]


def output(stack_info, key):
    return next(x["OutputValue"] for x in stack_info["Outputs"] if x["OutputKey"] == key)


def check_pair(base, run, silver, gold):
    # The two reports must describe the same run and the approved Batch 1 inputs.
    for key in ("run_id", "batch"):
        require(base[key] == run[key] == silver[key] == gold[key], "Wrong " + key)
    for key in ("base_silver", "base_gold"):
        require(silver[key] == base[key], "Wrong predecessor")
    require(silver["attempt"] == run["silver_attempt"] == gold["silver_attempt"]
            and run["gold_attempt"] == gold["gold_attempt"], "Mismatched attempts")


def report(bucket, path):
    files = aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix",
                "control/" + path + "/verified/").get("Contents", [])
    key, = [f["Key"] for f in files if f["Key"].endswith(".txt")]
    return aws("s3", "cp", f"s3://{bucket}/{key}", "-", "--only-show-errors")


def query(label, sql, evidence):
    # Workgroup enforces the results location and scan limit. No cached results.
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
    if q["StatementType"] == "DML":
        data = aws("athena", "get-query-results", "--query-execution-id", qid)["ResultSet"]["Rows"]
        rows = [[cell.get("VarCharValue") for cell in row["Data"]] for row in data[1:]]
    evidence[label] = dict(sql=sql, query_id=qid, rows=rows, scanned=stats.get("DataScannedInBytes", 0))
    EVIDENCE.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(label, rows, evidence[label]["scanned"], "bytes", flush=True)
    return rows


def publish(bucket, tables, evidence):
    # Copy the known Parquet schema, never the old partition locations.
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
        if existing.get(source, {}).get("PartitionKeys"):
            query("repair_" + source, f"MSCK REPAIR TABLE {DB}.{name}", evidence)


def compare_sql(old, new):
    # EXCEPT ALL preserves duplicate multiplicity. Test both directions.
    return f"""SELECT count(*) AS differences FROM (
        (SELECT * FROM {old} EXCEPT ALL SELECT * FROM {new})
        UNION ALL
        (SELECT * FROM {new} EXCEPT ALL SELECT * FROM {old})
    ) AS changes"""


def queue_test(intake, bucket, run, execution, evidence):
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
    event = {"eventName": "ObjectCreated:Put", "eventSource": "aws:s3",
             "eventTime": datetime.now(timezone.utc).isoformat(),
             "s3": {"bucket": {"name": bucket}, "object": {
                 "key": quote_plus(f"bronze/batch2/run={run}/manifest.json", safe="/")}}}
    start = str(int(time.time() * 1000))
    for body in ({"Records": []}, {"Records": [event]}):
        aws("sqs", "send-message", "--queue-url", url, "--message-body", json.dumps(body))
    print("Two messages sent. Allow about 30-45 minutes for redrive. Do not resend.", flush=True)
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
    base = json.loads(Path("output/workflow-batch2.json").read_text(encoding="utf-8-sig"))
    bucket = output(stack("storage"), "DataBucketName")
    machine = output(stack("workflow"), "StateMachineArn")
    require(machine.split(":")[4] == identity["Account"] and base["batch"] == "batch2"
            and re.fullmatch("[0-9a-f]{32}", base["run_id"]), "Unexpected account or batch")
    execution = machine.replace(":stateMachine:", ":execution:") + ":auto-batch2-" + base["run_id"]
    job = aws("stepfunctions", "describe-execution", "--execution-arn", execution)
    require(job["status"] == "SUCCEEDED", "Automatic Batch 2 must succeed first")
    run = json.loads(job["output"])
    for key in ("silver_attempt", "gold_attempt"):
        require(re.fullmatch("jr_[a-f0-9]{64}", run[key]), "Invalid attempt")
    rid = base["run_id"]
    s = f"batch2/run={rid}/attempt={run['silver_attempt']}"
    g = f"batch2/run={rid}/attempt={run['gold_attempt']}"
    silver, gold = report(bucket, "silver/" + s), report(bucket, "gold/" + g)
    check_pair(base, run, silver, gold)
    tag = run["gold_attempt"][3:15]
    paths = {"silver_order_payments_b2": f"silver/{s}/order_payments",
             "fact_order_reconciliation_b2": f"gold/{g}/fact_order_reconciliation",
             "agg_state_monthly_kpis_b2": f"gold/{g}/agg_state_monthly_kpis",
             "order_transitions_b2": f"control/gold/{g}/transitions"}
    paths.update({"reject_" + t: f"quarantine/{s}/{t}" for t in ("orders", "order_items", "order_payments")})
    tables = {k: (f"demo_{tag}_{k}", path) for k, path in paths.items()}
    evidence = {"attempt_tag": tag}
    publish(bucket, tables, evidence)
    for old, (new, _) in tables.items():
        if old.startswith("reject_"):
            reasons = query(old, f"SELECT error_reason, count(*) FROM {new} GROUP BY error_reason", evidence)
            require(sum(int(row[1]) for row in reasons) == silver["tables"][old[7:]]["rejected"]
                    and all(row[0] for row in reasons), "Quarantine mismatch")
        else:
            require(query(old, compare_sql(old, new), evidence) == [["0"]], "Replay differs from " + old)
    fact = tables["fact_order_reconciliation_b2"][0]
    sql = f"SELECT count(*), sum(expected_total), sum(paid_total) FROM {fact}"
    full = query("all_months", sql, evidence)
    month = query("one_month", sql + " WHERE purchase_year='2017' AND purchase_month='11'", evidence)
    require(full == [[str(gold["fact_rows"]), gold["gmv"], gold["paid"]]], "Financial mismatch")
    total, part = [evidence[k]["scanned"] for k in ("all_months", "one_month")]
    require(int(month[0][0]) > 0 and 0 < part < total, "Pruning unproven")
    print("Replay matches. Scan reduction %.2f%%" % (100 * (1 - part / total)))
    if args.test_dlq:
        queue_test(stack("intake"), bucket, rid, execution, evidence)


if __name__ == "__main__":
    main()
