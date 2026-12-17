"""Glue 5.1: check the immutable Batch 1 input before building a Silver snapshot."""

import json
import re
import sys

from pyspark.sql import SparkSession, functions as F

# Glue downloads this shared file using --extra-py-files. Local tests add src to sys.path.
from schemas import AMOUNTS, ATTRIBUTES, DATES, KEYS


def read_batch(spark, folder, run_id, batch="batch1"):
    """Batch 2 reuses customers from Silver. Both batches must match their manifest."""
    if batch not in ("batch1", "batch2"):
        raise ValueError("Unknown logical batch")
    tables = [t for t in KEYS if batch == "batch1" or t != "customers"]
    doc = json.loads(spark.read.text(folder + "manifest.json", wholetext=True).first().value)
    files = doc.get("files")
    if (type(doc.get("schema_version")) is not int or doc["schema_version"] != 1
            or doc.get("logical_batch_id") != batch or doc.get("run_id") != run_id
            or not isinstance(files, dict) or set(files) != {t + ".csv" for t in tables}
            or any(type(n) is not int or n <= 0 for n in files.values())):
        raise ValueError(f"Invalid {batch} manifest")

    inputs = {}
    for table in tables:
        name = table + ".csv"
        # Keep strings, leading zeros and raw rejected values. Each file is one CSV split.
        raw = spark.read.csv(folder + name, header=True, multiLine=True, escape='"',
                             mode="FAILFAST", inferSchema=False)
        required = KEYS[table] + ATTRIBUTES[table] + DATES.get(table, []) + AMOUNTS.get(table, [])
        missing = set(required) - set(raw.columns)
        reserved = {"source_row", "source_table", "logical_batch_id", "record_id",
                    "error_reason", "year", "month", "purchase_date"}
        if missing or reserved.intersection(raw.columns):
            raise ValueError(f"{table}: missing {sorted(missing)} or reserved column")
        if raw.rdd.getNumPartitions() != 1:
            raise ValueError("Expected one unsplit CSV per table for stable source row numbers")
        # With one split the IDs are consecutive. Materialize them before any shuffle.
        raw = raw.withColumn("source_row", F.monotonically_increasing_id() + 1).cache()
        actual = raw.count()
        print(f"COUNT {table} expected={files[name]} actual={actual}", flush=True)
        if actual != files[name]:
            raise ValueError(f"{table}: expected {files[name]}, got {actual}")
        inputs[table] = raw
    return inputs


def classify(raw, table, batch="batch1"):
    """Build SQL-like CASE expressions. Keep the original values on rejected records."""
    reasons, typed = [], {}

    def flag(condition, code):
        reasons.append(F.when(condition, code))

    def text(name):
        return F.regexp_replace(F.coalesce(F.col(name), F.lit("")), r"^\s+|\s+$", "")

    for name in KEYS[table]:
        typed[name] = text(name)
        flag(typed[name] == "", "MISSING_" + name.upper())

    for name in AMOUNTS.get(table, []):
        value = text(name)
        number = F.expr(f"try_cast(trim({name}) as decimal(18,2))")
        valid = value.rlike(r"^[+-]?[0-9]+(\.[0-9]{1,2})?$") & number.isNotNull()
        flag(~valid, "INVALID_" + name.upper())
        if name == "payment_value":
            flag(valid & (number <= 0), "NONPOSITIVE_PAYMENT")
        else:
            flag(valid & (number < 0), "NEGATIVE_" + name.upper())
        typed[name] = number

    for name in DATES.get(table, []):
        value = text(name)
        parsed = F.try_to_timestamp(value, F.lit("yyyy-MM-dd HH:mm:ss"))
        if table == "orders":
            parsed = F.coalesce(parsed, F.try_to_timestamp(value, F.lit("M/d/yyyy H:mm")))
        flag((value != "") & parsed.isNull(), "INVALID_" + name.upper())
        if name == "order_purchase_timestamp":
            flag(value == "", "MISSING_PURCHASE_TIMESTAMP")
        typed[name] = parsed

    tagged = raw.withColumn("error_reason", F.concat_ws("|", *reasons))
    bad = (tagged.where("error_reason <> ''")
           .withColumn("source_table", F.lit(table))
           .withColumn("logical_batch_id", F.lit(batch))
           .withColumn("record_id", F.concat(F.lit(f"{batch}/{table}/"), F.col("source_row"))))
    good = tagged.where("error_reason = ''").drop("error_reason", "source_row").withColumns(typed)
    return good, bad


def prepare(inputs):
    """Validate before deduplicating. A conflicting key stops the whole snapshot."""
    clean, rejected, stats = {}, {}, {}
    for table, raw in inputs.items():
        good, bad = classify(raw, table)
        unique = good.distinct().cache()
        count, invalid = unique.count(), bad.count()
        if unique.groupBy(*KEYS[table]).count().where("count > 1").limit(1).count():
            raise ValueError(f"{table}: conflicting values for one natural key")
        clean[table], rejected[table] = unique, bad
        stats[table] = {"silver": count, "rejected": invalid,
                        "duplicates": raw.count() - count - invalid}
        print("QUALITY", table, stats[table], flush=True)

    # Purchase month comes from orders. Left joins retain unlinked records.
    orders = clean["orders"].withColumn("purchase_date", F.to_date("order_purchase_timestamp"))
    clean["orders"] = orders
    for table in ("order_items", "order_payments", "customers"):
        key = "customer_id" if table == "customers" else "order_id"
        # Earliest purchase gives a single deterministic customer partition.
        lookup = orders.groupBy(key).agg(F.min("purchase_date").alias("purchase_date"))
        clean[table] = clean[table].join(lookup, key, "left")

    for table, df in clean.items():
        clean[table] = df.withColumns({
            col: F.coalesce(F.date_format("purchase_date", fmt), F.lit("unknown"))
            for col, fmt in [("year", "yyyy"), ("month", "MM")]
        })
    return clean, rejected, stats


def publish(spark, bucket, run_id, attempt, clean, rejected, stats):
    """Isolate retries. Consumers select one successful attempt, never scan the parent."""
    suffix = f"batch1/run={run_id}/attempt={attempt}/"
    root = f"s3://{bucket}/"
    for table, df in clean.items():
        path = root + "silver/" + suffix + table
        # Small training dataset. Keep partition file counts low.
        (df.coalesce(1).write.mode("errorifexists").partitionBy("year", "month")
         .parquet(path, compression="snappy"))
        if spark.read.parquet(path).count() != stats[table]["silver"]:
            raise ValueError(f"{table}: Silver read-back failed")
        if stats[table]["rejected"]:
            reject_path = root + "quarantine/" + suffix + table
            rejected[table].coalesce(1).write.mode("errorifexists").parquet(reject_path)
            if spark.read.parquet(reject_path).count() != stats[table]["rejected"]:
                raise ValueError(f"{table}: quarantine read-back failed")

    # Only the last write identifies a verified Silver snapshot. This is not Gold completion.
    report = {"run_id": run_id, "attempt": attempt, "tables": stats}
    spark.createDataFrame([(json.dumps(report),)], ["value"]).coalesce(1).write.text(
        root + "control/silver/" + suffix + "verified")
    print("SILVER_VERIFIED", json.dumps(report), flush=True)


def main():
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(sys.argv, ["BUCKET", "RUN_ID", "MODE"])
    bucket, run_id, mode = args["BUCKET"], args["RUN_ID"], args["MODE"]
    if not re.fullmatch("[0-9a-f]{32}", run_id) or mode not in ("verify", "silver"):
        raise ValueError("Expected a 32-character run ID and verify or silver mode")
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    inputs = read_batch(spark, f"s3://{bucket}/bronze/batch1/run={run_id}/", run_id)
    if mode == "silver":
        publish(spark, bucket, run_id, args["JOB_RUN_ID"], *prepare(inputs))
    print("BATCH1_FINISHED", mode, flush=True)


if __name__ == "__main__":
    main()
