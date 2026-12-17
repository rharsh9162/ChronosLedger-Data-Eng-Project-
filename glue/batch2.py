"""Late payments for the two-batch contract. Keep Batch 1 immutable for recovery."""

import json
import sys

from pyspark.sql import SparkSession, functions as F

from batch1_gold import FACT_SQL, KPI_SQL
from batch1_silver import classify, read_batch
from schemas import KEYS

FACT = "fact_order_reconciliation"
KPI = "agg_state_monthly_kpis"
PAY = "order_payments"
PERIOD = ["purchase_year", "purchase_month"]
GROUP = PERIOD + ["customer_state"]


def added_rows(previous, incoming, table):
    # EXCEPT DISTINCT removes replays. A changed value at the same key is ambiguous.
    new = incoming.subtract(previous.select(*incoming.columns)).cache()
    keys = KEYS[table]
    if (new.join(previous, keys, "left_semi").limit(1).count()
            or new.groupBy(*keys).count().where("count > 1").limit(1).count()):
        raise ValueError(f"Conflicting natural keys in {table}")
    return new


def merge(spark, old, raw):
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
    stats = dict(rejected=rejected, inserted=inserted,
                 replayed=raw[PAY].count() - rejected[PAY] - inserted)
    if not inserted:
        return {t: old[t] for t in (PAY, FACT, KPI)}, rejects, None, stats

    # Only new payment IDs can change orders. Orphans keep their IDs and unknown date.
    ids = payments.select("order_id").distinct().cache()
    dates = old["orders"].select("order_id", "purchase_date", "year", "month")
    additions = payments.join(dates, "order_id", "left").fillna(
        {"year": "unknown", "month": "unknown"})
    current = old[PAY].unionByName(additions).cache()
    for table in ("orders", "order_items", PAY):
        source = current if table == PAY else old[table]
        # Include ALL payments for affected orders, including earlier installments.
        source.join(ids, "order_id", "left_semi").createOrReplaceTempView(table)
    old["customers"].createOrReplaceTempView("customers")
    changes = spark.sql(FACT_SQL).cache()
    fact = old[FACT].join(ids, "order_id", "left_anti").unionByName(changes).cache()

    # Payment-only changes cannot move a real order between months or states.
    # Rebuild entire affected groups so distinct buyers and rate denominators stay correct.
    known = fact.where("order_exists").fillna({"customer_state": "unknown"})
    groups = (changes.where("order_exists").select(*GROUP)
              .fillna({"customer_state": "unknown"}).distinct().cache())
    known.join(groups, GROUP, "left_semi").createOrReplaceTempView("fact")
    kpis = old[KPI].join(groups, GROUP, "left_anti").unionByName(spark.sql(KPI_SQL)).cache()

    before = old[FACT].select("order_id", F.col("reconciliation_status").alias("before"))
    transitions = (changes.select("order_id", F.col("reconciliation_status").alias("after"))
                   .join(before, "order_id", "left").fillna({"before": "NEW"}).cache())
    stats.update(affected=ids.count(), groups=groups.count(),
                 transitions={r.before + "->" + r.after: r["count"]
                              for r in transitions.groupBy("before", "after").count().collect()})
    return {PAY: current, FACT: fact, KPI: kpis}, rejects, transitions, stats


def validate(result, orders):
    """Reconcile money across payment, order and state grains. Orphans are fact-only."""
    payments, fact, kpis = result[PAY], result[FACT], result[KPI]
    for frame, keys in [(payments, KEYS[PAY]), (fact, ["order_id"]), (kpis, GROUP)]:
        if frame.groupBy(*keys).count().where("count > 1").limit(1).count():
            raise ValueError("Duplicate output key")
    expected = payments.groupBy("order_id").agg(F.sum("payment_value").alias("amount"))
    if (fact.join(expected, "order_id", "full")
            .where("paid_total IS NULL OR paid_total <> coalesce(amount, 0)").limit(1).count()):
        raise ValueError("Payment lost or doubled")
    known = fact.where("order_exists").agg(F.count("*"), F.sum("expected_total"), F.sum("paid_total")).first()
    totals = kpis.agg(F.sum("total_orders"), F.sum("gmv"), F.sum("total_paid_total")).first()
    if known[0] != orders.count() or tuple(known) != tuple(totals):
        raise ValueError("KPI reconciliation failed")
    return dict(payments=payments.count(), facts=fact.count(), kpis=kpis.count(),
                paid=str(fact.agg(F.sum("paid_total")).first()[0]), known_paid=str(known[2]),
                statuses={r.reconciliation_status: r["count"]
                          for r in fact.groupBy("reconciliation_status").count().collect()})


def predecessor(spark, root, args):
    """Require matching Silver and Gold verification reports before reading any delta."""
    run = args["BASE_RUN"]
    old = {}
    for layer, attempt, names in [
        ("silver", args["SILVER_ATTEMPT"], list(KEYS)),
        ("gold", args["GOLD_ATTEMPT"], [FACT, KPI]),
    ]:
        suffix = f"{layer}/batch1/run={run}/attempt={attempt}"
        line, = spark.read.text(f"{root}/control/{suffix}/verified/").take(2)
        report = json.loads(line.value)
        if report["run_id"] != run:
            raise ValueError("Wrong predecessor run")
        if layer == "silver":
            if report["attempt"] != attempt:
                raise ValueError("Wrong Silver attempt")
            counts = {t: report["tables"][t]["silver"] for t in names}
        else:
            if report["gold_attempt"] != attempt or report["silver_attempt"] != args["SILVER_ATTEMPT"]:
                raise ValueError("Gold was built from a different snapshot")
            counts = {FACT: report["fact_rows"], KPI: report["kpi_rows"]}
        for name in names:
            old[name] = spark.read.parquet(f"{root}/{suffix}/{name}/").cache()
            if old[name].count() != counts[name]:
                raise ValueError(f"Incomplete predecessor: {name}")
    return old


def main():
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(sys.argv, ["BUCKET", "BASE_RUN", "RUN_ID", "SILVER_ATTEMPT", "GOLD_ATTEMPT"])
    root, run = "s3://" + args["BUCKET"], args["RUN_ID"]
    spark = SparkSession.builder.getOrCreate()
    for key, value in {"session.timeZone": "UTC", "ansi.enabled": "true",
                       "legacy.timeParserPolicy": "CORRECTED", "shuffle.partitions": "8",
                       "sources.partitionColumnTypeInference.enabled": "false",
                       "csv.parser.columnPruning.enabled": "false"}.items():
        spark.conf.set("spark.sql." + key, value)
    old = predecessor(spark, root, args)
    raw = read_batch(spark, f"{root}/bronze/batch2/run={run}/", run, "batch2")
    result, rejects, changes, stats = merge(spark, old, raw)
    stats.update(validate(result, old["orders"]))
    print("BATCH2_CHECK", json.dumps(stats), flush=True)

    # Each retry reads the same immutable predecessors, never its own partial output.
    suffix = f"batch2/run={run}/attempt={args['JOB_RUN_ID']}"
    def publish(frame, layer, name, partitions=()):
        path = f"{root}/{layer}/{suffix}/{name}/"
        writer = frame.coalesce(1).write.mode("errorifexists")
        if partitions:
            writer = writer.partitionBy(*partitions)
        writer.parquet(path, compression="snappy")
        if spark.read.parquet(path).count() != frame.count():
            raise ValueError(f"Read-back failed: {name}")

    for table, bad in rejects.items():
        if stats["rejected"][table]:
            publish(bad, "quarantine", table)
    publish(result[PAY], "silver", PAY, ["year", "month"])
    for name in (FACT, KPI):
        publish(result[name], "gold", name, PERIOD)
    if changes is not None:
        publish(changes, "control", "transitions")
    stats.update({k: args[k] for k in ("BASE_RUN", "RUN_ID", "SILVER_ATTEMPT", "GOLD_ATTEMPT", "JOB_RUN_ID")})
    spark.createDataFrame([(json.dumps(stats),)], ["value"]).coalesce(1).write.text(
        f"{root}/control/{suffix}/verified/")
    print("BATCH2_VERIFIED", json.dumps(stats), flush=True)


if __name__ == "__main__":
    main()
