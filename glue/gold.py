"""One verified Silver attempt -> one isolated Gold snapshot, using Spark SQL."""

import json
import sys

from pyspark.sql import SparkSession, functions as F
from schemas import KEYS


# Aggregate each child independently. Joining both raw children would multiply money.
FACT_SQL = """
WITH items AS (
    SELECT order_id, SUM(price + freight_value) AS expected_total
    FROM order_items GROUP BY order_id
), payments AS (
    SELECT order_id, SUM(payment_value) AS paid_total
    FROM order_payments GROUP BY order_id
), amounts AS (
    SELECT COALESCE(o.order_id, p.order_id) AS order_id,
           o.order_id IS NOT NULL AS order_exists, o.customer_id,
           c.customer_unique_id, c.customer_city, c.customer_state,
           o.order_status, o.order_purchase_timestamp,
           o.order_delivered_customer_date, o.order_estimated_delivery_date,
           CAST(COALESCE(i.expected_total, 0) AS DECIMAL(28,2)) AS expected_total,
           CAST(COALESCE(p.paid_total, 0) AS DECIMAL(28,2)) AS paid_total
    FROM orders o
    LEFT JOIN items i ON o.order_id = i.order_id
    FULL OUTER JOIN payments p ON o.order_id = p.order_id
    LEFT JOIN customers c ON o.customer_id = c.customer_id
)
SELECT *,
       CASE WHEN NOT order_exists THEN 'ORPHAN_PAYMENT'
            WHEN paid_total = 0 THEN 'UNPAID_PENDING'
            WHEN ABS(expected_total - paid_total) <= 0.01 THEN 'MATCHED'
            ELSE 'AMOUNT_MISMATCH' END AS reconciliation_status,
       order_delivered_customer_date > order_estimated_delivery_date AS is_late_delivery,
       datediff(order_delivered_customer_date, order_estimated_delivery_date) AS delivery_delay_days,
       COALESCE(date_format(order_purchase_timestamp, 'yyyy'), 'unknown') AS purchase_year,
       COALESCE(date_format(order_purchase_timestamp, 'MM'), 'unknown') AS purchase_month
FROM amounts
"""

# A null SLA outcome is excluded from the rate denominator. Keep the counts for audit.
KPI_SQL = """
WITH metrics AS (
    SELECT purchase_year, purchase_month, COALESCE(customer_state, 'unknown') AS customer_state,
           COUNT(*) AS total_orders, SUM(expected_total) AS gmv,
           SUM(paid_total) AS total_paid_total,
           COUNT(DISTINCT customer_unique_id) AS unique_customers,
           COUNT_IF(reconciliation_status = 'AMOUNT_MISMATCH') AS amount_mismatch,
           COUNT_IF(reconciliation_status = 'UNPAID_PENDING') AS unpaid_pending,
           COUNT(is_late_delivery) AS eligible_delivery_count,
           COUNT_IF(is_late_delivery) AS late_delivery_count
    FROM fact WHERE order_exists
    GROUP BY purchase_year, purchase_month, COALESCE(customer_state, 'unknown')
)
SELECT *,
       CAST(100.0 * amount_mismatch / total_orders AS DECIMAL(7,2)) AS mismatch_rate_pct,
       CAST(100.0 * late_delivery_count / NULLIF(eligible_delivery_count, 0)
            AS DECIMAL(7,2)) AS late_delivery_rate_pct
FROM metrics
"""


def build(spark, tables):
    for name, frame in tables.items():
        frame.createOrReplaceTempView(name)
    fact = spark.sql(FACT_SQL).cache()
    fact.createOrReplaceTempView("fact")
    kpis = spark.sql(KPI_SQL).cache()
    kpis.createOrReplaceTempView("kpis")

    # Fail before publishing if joins changed the grain, lost payments or duplicated GMV.
    check = spark.sql("""
        SELECT COUNT(*) AS n, COUNT(DISTINCT order_id) AS ids,
               COUNT_IF(order_exists) AS real, SUM(paid_total) AS paid,
               SUM(expected_total) AS gmv, SUM(IF(order_exists, paid_total, 0)) AS known_paid
        FROM fact
    """).first()
    ledger = spark.sql("""
        SELECT (SELECT COUNT(*) FROM orders) AS orders,
               (SELECT SUM(price + freight_value) FROM order_items) AS gmv,
               (SELECT SUM(payment_value) FROM order_payments) AS paid,
               (SELECT COUNT(*) FROM (SELECT order_id FROM orders
                                      UNION SELECT order_id FROM order_payments)) AS ids
    """).first()
    rollup = spark.sql("""
        SELECT SUM(total_orders) AS n, SUM(gmv) AS gmv, SUM(total_paid_total) AS paid FROM kpis
    """).first()
    if not (check.n == check.ids == ledger.ids and check.real == ledger.orders == rollup.n
            and check.paid == ledger.paid and check.known_paid == rollup.paid
            and check.gmv == ledger.gmv == rollup.gmv):
        raise ValueError("Gold grain or financial reconciliation failed")
    statuses = {r.reconciliation_status: r["count"]
                for r in fact.groupBy("reconciliation_status").count().collect()}
    report = dict(fact_rows=check.n, kpi_rows=kpis.count(), paid=str(check.paid),
                  gmv=str(check.gmv), statuses=statuses)
    print("GOLD_CHECK", json.dumps(report), flush=True)
    return fact, kpis, report


FACT = "fact_order_reconciliation"
KPI = "agg_state_monthly_kpis"
PAY = "order_payments"
PERIOD = ["purchase_year", "purchase_month"]
GROUP = PERIOD + ["customer_state"]


def reconcile(spark, old, current, ids):
    """Recompute only the orders named by the verified Silver change set."""
    stats = {}
    if ids is None:
        return old[FACT], old[KPI], None, stats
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
    return fact, kpis, transitions, stats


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


def load_increment(spark, root, run, source, marker):
    # Unchanged customers, items and orders still belong to the pinned first snapshot.
    old = {}
    for layer, base, names in [("silver", marker["base_silver"], ["orders", "order_items", "customers"]),
                               ("gold", marker["base_gold"], [FACT, KPI])]:
        suffix = f"{layer}/batch1/run={run}/attempt={base}"
        line, = spark.read.text(f"{root}/control/{suffix}/verified/").take(2)
        report = json.loads(line.value)
        if report["run_id"] != run:
            raise ValueError("Wrong predecessor run")
        if layer == "silver":
            if report["attempt"] != base:
                raise ValueError("Wrong base Silver")
            counts = {name: report["tables"][name]["silver"] for name in names}
        else:
            if report["gold_attempt"] != base or report["silver_attempt"] != marker["base_silver"]:
                raise ValueError("Wrong base Gold")
            counts = {FACT: report["fact_rows"], KPI: report["kpi_rows"]}
        for name in names:
            old[name] = spark.read.parquet(f"{root}/{suffix}/{name}/").cache()
            if old[name].count() != counts[name]:
                raise ValueError(f"Incomplete predecessor: {name}")

    current = spark.read.parquet(f"{root}/silver/{source}/{PAY}/").cache()
    if current.count() != marker["tables"][PAY]["silver"]:
        raise ValueError("Incomplete Silver payments")
    ids = None
    if marker["affected"]:
        ids = spark.read.parquet(f"{root}/control/silver/{source}/affected/").cache()
        if ids.distinct().count() != marker["affected"]:
            raise ValueError("Incomplete affected IDs")
    fact, kpis, transitions, stats = reconcile(spark, old, current, ids)
    stats.update(validate({FACT: fact, KPI: kpis, PAY: current}, old["orders"]))
    stats.update(fact_rows=stats["facts"], kpi_rows=stats["kpis"], gmv=str(fact.agg(F.sum("expected_total")).first()[0]))
    print("GOLD_CHECK", json.dumps(stats), flush=True)
    return fact, kpis, transitions, stats


def main():
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(sys.argv, ["BUCKET", "CHECKED_RUN", "RUN_ID", "SILVER_ATTEMPT", "BATCH"])
    if args["CHECKED_RUN"] != args["RUN_ID"]:
        raise ValueError("Workflow and Glue source run IDs differ")
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    root = "s3://" + args["BUCKET"]
    run = args["RUN_ID"]
    attempt = args["SILVER_ATTEMPT"]
    batch = args["BATCH"]
    if batch not in ("batch1", "batch2"):
        raise ValueError("Unexpected batch")
    source = f"{batch}/run={run}/attempt={attempt}"
    # The Silver job wrote one JSON line only after reading its Parquet outputs back.
    line, = spark.read.text(f"{root}/control/silver/{source}/verified/").take(2)
    marker = json.loads(line.value)
    if marker["run_id"] != run or marker["attempt"] != attempt:
        raise ValueError("Wrong Silver verification report")
    if marker.get("batch", "batch1") != batch:
        raise ValueError("Wrong Silver batch")
    transitions = None
    if batch == "batch2":
        fact, kpis, transitions, report = load_increment(spark, root, run, source, marker)
    else:
        tables = {}
        for name in ("orders", "order_items", "order_payments", "customers"):
            frame = spark.read.parquet(f"{root}/silver/{source}/{name}/").cache()
            if frame.count() != marker["tables"][name]["silver"]:
                raise ValueError(f"Silver count mismatch for {name}")
            tables[name] = frame

        fact, kpis, report = build(spark, tables)
    # A failed job leaves an isolated attempt. Never mix attempts when querying Gold.
    dest = f"{batch}/run={run}/attempt={args['JOB_RUN_ID']}"
    for name, frame, count in [("fact_order_reconciliation", fact, report["fact_rows"]),
                               ("agg_state_monthly_kpis", kpis, report["kpi_rows"])]:
        path = f"{root}/gold/{dest}/{name}/"
        (frame.coalesce(1).write.mode("errorifexists")
         .partitionBy("purchase_year", "purchase_month").parquet(path, compression="snappy"))
        if spark.read.parquet(path).count() != count:
            raise ValueError(f"Gold read-back failed for {name}")
    if transitions is not None:
        path = f"{root}/control/gold/{dest}/transitions/"
        transitions.coalesce(1).write.mode("errorifexists").parquet(path)
        if spark.read.parquet(path).count() != report["affected"]:
            raise ValueError("Transitions read-back failed")
    report.update(batch=batch, run_id=run, silver_attempt=attempt, gold_attempt=args["JOB_RUN_ID"])
    spark.createDataFrame([(json.dumps(report),)], ["value"]).coalesce(1).write.text(
        f"{root}/control/gold/{dest}/verified/")
    print("GOLD_VERIFIED", json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
