"""Glue 5.1: check either immutable batch before building a Silver snapshot."""

# 06 / 09 | Bronze CSV to clean Parquet. Start at main(). Both batches pass read_batch. The
# first builds a baseline through prepare. The second uses incremental to update only payments.
# Gold receives the verified attempt ID and reads the files independently.
import json
import re
import sys

# SparkSession is the entry point for data access and SQL settings. F builds distributed column
# expressions. Transformations such as where describe work. Actions such as count and writes
# make Spark execute that plan.
from pyspark.sql import SparkSession, functions as F

# Glue downloads this shared file using --extra-py-files. Local tests add src to sys.path.
from schemas import AMOUNTS, ATTRIBUTES, DATES, KEYS


def read_batch(spark, folder, run_id, batch="batch1"):
    """Batch 2 reuses customers from Silver. Both batches must match their manifest."""
    if batch not in ("batch1", "batch2"):
        raise ValueError("Unknown logical batch")
    tables = [t for t in KEYS if batch == "batch1" or t != "customers"]
    # wholetext keeps a formatted multi-line JSON file together. first brings just this small
    # manifest row to the driver. The much larger CSV DataFrames stay in Spark.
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
        # multiLine supports quoted fields containing line breaks. A structurally unreadable
        # CSV fails the job. Reading fields as strings lets classify separate business-rule
        # failures into quarantine instead of losing the original text.
        raw = spark.read.csv(folder + name, header=True, multiLine=True, escape='"',
                             mode="FAILFAST", inferSchema=False)
        required = KEYS[table] + ATTRIBUTES[table] + DATES.get(table, []) + AMOUNTS.get(table, [])
        missing = set(required) - set(raw.columns)
        # These fields are derived by our pipeline. Accepting a source column with one of these
        # names could silently replace its value when we call withColumn.
        reserved = {"source_row", "source_table", "logical_batch_id", "record_id",
                    "error_reason", "year", "month", "purchase_date"}
        if missing or reserved.intersection(raw.columns):
            raise ValueError(f"{table}: missing {sorted(missing)} or reserved column")
        if raw.rdd.getNumPartitions() != 1:
            raise ValueError("Expected one unsplit CSV per table for stable source row numbers")
        # With one split the IDs are consecutive. Materialize them before any shuffle.
        raw = raw.withColumn("source_row", F.monotonically_increasing_id() + 1).cache()
        # count populates the cache for later validation. The source_row value is a one-based
        # data-record number within this single split. It is not a physical line number for a
        # multiline CSV or a business key.
        actual = raw.count()
        print(f"COUNT {table} expected={files[name]} actual={actual}", flush=True)
        if actual != files[name]:
            raise ValueError(f"{table}: expected {files[name]}, got {actual}")
        inputs[table] = raw
    return inputs


def classify(raw, table, batch="batch1"):
    """Build SQL-like CASE expressions. Keep the original values on rejected records."""
    reasons, typed = [], {}

    # Each call builds CASE WHEN condition THEN code END. A false condition yields NULL. We
    # collect expressions here so the final projection can retain several reasons on one
    # rejected row.
    def flag(condition, code):
        reasons.append(F.when(condition, code))

    def text(name):
        # F.col references row data. F.lit makes a constant. coalesce picks the first non-null
        # value, so a missing key becomes an empty string. The regex strips surrounding
        # whitespace.
        return F.regexp_replace(F.coalesce(F.col(name), F.lit("")), r"^\s+|\s+$", "")

    for name in KEYS[table]:
        typed[name] = text(name)
        flag(typed[name] == "", "MISSING_" + name.upper())

    for name in AMOUNTS.get(table, []):
        value = text(name)
        # try_cast returns NULL on conversion failure. DECIMAL(18,2) stores cents exactly. The
        # regex also rejects extra fractional digits that a decimal cast might otherwise round.
        # & and ~ combine or invert Spark conditions row by row.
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
        # Try the canonical format first, then the alternative order format. An empty optional
        # delivery date remains NULL, whereas nonempty unreadable text is rejected. Gold needs
        # that distinction for its late-delivery denominator.
        parsed = F.try_to_timestamp(value, F.lit("yyyy-MM-dd HH:mm:ss"))
        if table == "orders":
            parsed = F.coalesce(parsed, F.try_to_timestamp(value, F.lit("M/d/yyyy H:mm")))
        flag((value != "") & parsed.isNull(), "INVALID_" + name.upper())
        if name == "order_purchase_timestamp":
            flag(value == "", "MISSING_PURCHASE_TIMESTAMP")
        typed[name] = parsed

    # *reasons expands the list into separate expressions. concat_ws skips NULLs and joins
    # failures with a pipe. withColumns(typed) applies parsed values only on the clean branch.
    # A rejected row keeps its source fields and a traceable batch/table/row label.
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
        # distinct removes identical validated rows. GROUP BY the natural key then detects
        # disagreements, such as the same payment sequence carrying two different amounts.
        # Keeping either version arbitrarily would change the ledger.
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
        # Reduce to one date per join key before enriching each table. A lookup with two rows
        # for the same customer would duplicate that customer in a join. A left join still
        # keeps payments with no matching order.
        lookup = orders.groupBy(key).agg(F.min("purchase_date").alias("purchase_date"))
        clean[table] = clean[table].join(lookup, key, "left")

    for table, df in clean.items():
        # The comprehension creates two expressions. Formatting as strings preserves 01 through
        # 09. An orphan lands under year=unknown/month=unknown and remains available for Gold.
        clean[table] = df.withColumns({
            col: F.coalesce(F.date_format("purchase_date", fmt), F.lit("unknown"))
            for col, fmt in [("year", "yyyy"), ("month", "MM")]
        })
    return clean, rejected, stats


def publish(spark, bucket, run_id, attempt, clean, rejected, stats, batch="batch1", lineage=None):
    """Isolate retries. Consumers select one successful attempt, never scan the parent."""
    suffix = f"{batch}/run={run_id}/attempt={attempt}/"
    root = f"s3://{bucket}/"
    for table, df in clean.items():
        path = root + "silver/" + suffix + table
        # Small training dataset. Keep partition file counts low.
        # DataFrame.coalesce(1) reduces the number of writer tasks, unlike F.coalesce for
        # NULLs. partitionBy still makes separate date directories. One writer is convenient
        # for this exercise but can bottleneck a large dataset.
        (df.coalesce(1).write.mode("errorifexists").partitionBy("year", "month")
         .parquet(path, compression="snappy"))
        if spark.read.parquet(path).count() != stats[table]["silver"]:
            raise ValueError(f"{table}: Silver read-back failed")
    for table in rejected:
        if stats[table]["rejected"]:
            reject_path = root + "quarantine/" + suffix + table
            rejected[table].coalesce(1).write.mode("errorifexists").parquet(reject_path)
            if spark.read.parquet(reject_path).count() != stats[table]["rejected"]:
                raise ValueError(f"{table}: quarantine read-back failed")

    # Only the last write identifies a verified Silver snapshot. This is not Gold completion.
    # The marker is one JSON line inside a Spark text directory. ** expands optional Batch 2
    # fields into the same dictionary. A crash before this write may leave files in S3, so
    # consumers must require the marker and check its attempt ID.
    report = {"run_id": run_id, "attempt": attempt, "tables": stats, "batch": batch, **(lineage or {})}
    spark.createDataFrame([(json.dumps(report),)], ["value"]).coalesce(1).write.text(
        root + "control/silver/" + suffix + "verified")
    print("SILVER_VERIFIED", json.dumps(report), flush=True)


PAY = "order_payments"


def added_rows(previous, incoming, table):
    # EXCEPT DISTINCT removes replays. A changed value at the same key is ambiguous.
    # Spark matches set-operation columns by position. Project the old table into the incoming
    # order and remove derived date columns first. Example: a repeated (A,1,60) disappears,
    # while (A,1,65) survives subtraction and fails the key check below.
    new = incoming.subtract(previous.select(*incoming.columns)).cache()
    keys = KEYS[table]
    # left_semi is SQL EXISTS. It returns only new rows whose keys already occur in the
    # previous snapshot. The second condition checks conflicts within this delivery. limit(1)
    # asks only whether any offending row exists.
    if (new.join(previous, keys, "left_semi").limit(1).count()
            or new.groupBy(*keys).count().where("count > 1").limit(1).count()):
        raise ValueError(f"Conflicting natural keys in {table}")
    return new


def merge_payments(old, raw):
    rejects, rejected = {}, {}
    for table, frame in raw.items():
        good, bad = classify(frame, table, "batch2")
        rejects[table] = bad
        rejected[table] = bad.count()
        delta = added_rows(old[table], good, table)
        # The generator sends only invalid examples or replays outside payments.
        if table != PAY and delta.limit(1).count():
            raise ValueError("New orders/items require a separate update policy")
        if table == PAY:
            payments = delta

    inserted = payments.count()
    # Account for payment input as rejected + inserted + replayed. This replay count includes
    # valid copies collapsed within the new batch as well as matches against the baseline.
    stats = dict(rejected=rejected, inserted=inserted,
                 replayed=raw[PAY].count() - rejected[PAY] - inserted)

    # Only new payment IDs can change orders. Orphans keep their IDs and unknown date.
    dates = old["orders"].select("order_id", "purchase_date", "year", "month")
    additions = payments.join(dates, "order_id", "left").fillna(
        {"year": "unknown", "month": "unknown"})
    # unionByName aligns columns like a UNION ALL with matching projections. It does no
    # deduplication, so it must follow added_rows. Several new payments can affect one order.
    # Return each changed order ID once for Gold.
    current = old[PAY].unionByName(additions).cache()
    return current, rejects, payments.select("order_id").distinct(), stats


def incremental(spark, bucket, run, attempt, raw, base_silver, base_gold):
    # Both batches in this release share the same generated run ID.
    root = f"s3://{bucket}/"
    silver = f"silver/batch1/run={run}/attempt={base_silver}"
    gold = f"gold/batch1/run={run}/attempt={base_gold}"

    def report(path):
        # Take up to two records, then require exactly one by tuple unpacking. A missing or
        # ambiguous report must fail before we read predecessor tables.
        line, = spark.read.text(root + "control/" + path + "/verified/").take(2)
        return json.loads(line.value)

    # The source run ID alone cannot distinguish retries. Confirm that the selected Batch 1
    # Gold report actually consumed the selected Batch 1 Silver attempt.
    before, completed = report(silver), report(gold)
    if (before["attempt"] != base_silver or before["run_id"] != run
            or completed["run_id"] != run or completed["silver_attempt"] != base_silver
            or completed["gold_attempt"] != base_gold):
        raise ValueError("Expected matching verified Batch 1 Silver and Gold")
    old = {}
    for name in raw:
        old[name] = spark.read.parquet(f"{root}{silver}/{name}/").cache()
        if old[name].count() != before["tables"][name]["silver"]:
            raise ValueError(f"Incomplete base table {name}")

    current, rejected, ids, metrics = merge_payments(old, raw)
    # Persist the change set before the report. Gold can retry without rerunning Silver.
    path = f"{root}control/silver/batch2/run={run}/attempt={attempt}/affected/"
    affected = ids.count()
    if affected:
        ids.coalesce(1).write.mode("errorifexists").parquet(path)
        if spark.read.parquet(path).count() != affected:
            raise ValueError("Affected ID read-back failed")
    stats = {name: {"rejected": count} for name, count in metrics["rejected"].items()}
    stats[PAY]["silver"] = current.count()
    lineage = dict(base_silver=base_silver, base_gold=base_gold, affected=affected, metrics=metrics)
    publish(spark, bucket, run, attempt, {PAY: current}, rejected, stats, "batch2", lineage)


def main():
    from awsglue.utils import getResolvedOptions

    # Glue converts --BATCH and other command-line flags to dictionary keys without the dashes.
    # RUN_ID is pinned in the job definition. CHECKED_RUN comes from readiness. JOB_RUN_ID
    # identifies this particular Glue execution.
    args = getResolvedOptions(sys.argv, ["BUCKET", "CHECKED_RUN", "RUN_ID", "MODE", "BATCH", "BASE_SILVER", "BASE_GOLD"])
    bucket, run_id, mode = args["BUCKET"], args["RUN_ID"], args["MODE"]
    if not re.fullmatch("[0-9a-f]{32}", run_id) or mode not in ("verify", "silver"):
        raise ValueError("Expected a 32-character run ID and verify or silver mode")
    if args["CHECKED_RUN"] != args["RUN_ID"]:
        raise ValueError("Workflow and Glue source run IDs differ")
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    # Disable CSV column pruning so a count and a later projection parse all columns
    # consistently. Keep partition types as strings when reading back 01 and unknown.
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    batch = args["BATCH"]
    inputs = read_batch(spark, f"s3://{bucket}/bronze/{batch}/run={run_id}/", run_id, batch)
    # Verify mode stops after reading and counting. Silver mode writes a new attempt.
    # *prepare(inputs) unpacks clean frames, rejected frames and counts into the three
    # positional arguments of publish.
    if mode == "silver":
        if batch == "batch1":
            publish(spark, bucket, run_id, args["JOB_RUN_ID"], *prepare(inputs))
        else:
            incremental(spark, bucket, run_id, args["JOB_RUN_ID"], inputs,
                        args["BASE_SILVER"], args["BASE_GOLD"])
    print(batch, "FINISHED", mode, flush=True)


if __name__ == "__main__":
    main()
