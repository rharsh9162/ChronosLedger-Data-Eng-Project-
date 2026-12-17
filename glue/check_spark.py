"""Offline Spark check for generated Batch 1 CSVs. No AWS calls or dataset writes."""

import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from batch1_silver import classify, prepare, read_batch


def check(spark, run_id):
    folder = ROOT / "data" / "generated" / run_id / "batch1"
    inputs = read_batch(spark, folder.as_posix() + "/", run_id)
    clean, bad, stats = prepare(inputs)
    for table, frame in clean.items():
        # Verify joins did not silently multiply rows.
        assert frame.count() == stats[table]["silver"]
        assert not frame.where("year IS NULL OR month IS NULL").take(1)
    assert sum(s["silver"] for s in stats.values()) == 405020
    assert sum(s["rejected"] for s in stats.values()) == 9
    assert bad["order_payments"].filter("error_reason = 'NONPOSITIVE_PAYMENT'").count() == 9

    # Simulate a duplicate and a payment with no matching order.
    payments = inputs["order_payments"]
    one = payments.where("cast(payment_value as double) > 0").limit(1)
    copy = one.unionByName(one)
    good, _ = classify(copy, "order_payments")
    assert good.distinct().count() == 1
    orphan = one.withColumn("order_id", F.lit("unlinked"))
    _, invalid = classify(orphan, "order_payments")
    assert invalid.count() == 0
    print("PASS: Batch 1 Silver checks")


if __name__ == "__main__":
    session = (SparkSession.builder.master("local[2]").appName("SilverChecks")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
               .config("spark.sql.csv.parser.columnPruning.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        check(session, sys.argv[1])
    finally:
        session.stop()
