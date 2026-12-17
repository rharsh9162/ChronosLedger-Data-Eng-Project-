"""Spark checks using synthetic edge cases and the generated seed 42 batch, in memory."""

import sys

from check_spark import ROOT, SparkSession, prepare, read_batch
from batch1_gold import build


def fixture(spark):
    # A has two items and two payments. Its one-cent difference is still a match.
    tables = {
        "orders": spark.sql("""
            SELECT id order_id, 'C' customer_id, 'sent' order_status,
                   timestamp '2017-01-01' order_purchase_timestamp,
                   IF(id='B', NULL, timestamp '2017-01-05') order_delivered_customer_date,
                   IF(id='D', NULL, timestamp '2017-01-04') order_estimated_delivery_date
            FROM VALUES ('A'),('B'),('D') AS t(id)"""),
        "customers": spark.sql("SELECT 'C' customer_id, 'U' customer_unique_id, 'X' customer_city, 'SP' customer_state"),
        "order_items": spark.sql("""
            SELECT * FROM VALUES ('A',4.00,1.00),('A',5.00,0.00),('D',7.00,0.00)
            AS t(order_id,price,freight_value)"""),
        "order_payments": spark.sql("""
            SELECT * FROM VALUES ('A',4.00),('A',5.99),('D',7.02),('Z',3.00)
            AS t(order_id,payment_value)"""),
    }
    fact, kpis, _ = build(spark, tables)
    rows = {row.order_id: row for row in fact.collect()}
    assert rows["A"].reconciliation_status == "MATCHED" and rows["A"].delivery_delay_days == 1
    assert rows["B"].reconciliation_status == "UNPAID_PENDING" and rows["B"].is_late_delivery is None
    assert rows["D"].reconciliation_status == "AMOUNT_MISMATCH" and rows["D"].delivery_delay_days is None
    assert rows["Z"].reconciliation_status == "ORPHAN_PAYMENT" and rows["Z"].purchase_month == "unknown"
    kpi, = kpis.collect()
    assert kpi.total_orders == 3 and kpi.unique_customers == 1 and kpi.late_delivery_rate_pct == 100
    spark.catalog.clearCache()


if __name__ == "__main__":
    spark = (SparkSession.builder.master("local[2]").appName("CheckGold")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.ansi.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        fixture(spark)
        run = sys.argv[1]
        folder = ROOT / "data" / "generated" / run / "batch1"
        clean, _, _ = prepare(read_batch(spark, folder.as_posix() + "/", run))
        _, _, report = build(spark, clean)
        assert report["fact_rows"] == 99441 and report["paid"] == "14416243.24"
        print("PASS: Gold checks")
    finally:
        spark.stop()
