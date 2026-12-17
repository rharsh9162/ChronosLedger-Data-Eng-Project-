"""Offline integration check. Reapply the same inputs to the merged state in memory."""

import sys
from check_spark import ROOT, SparkSession, prepare, read_batch
from gold import build
from gold import FACT, KPI, PAY, reconcile, validate
from silver import merge_payments


def merge(spark, old, incoming):
    current, bad, ids, stats = merge_payments(old, incoming)
    fact, kpis, transitions, changes = reconcile(spark, old, current, ids if stats["inserted"] else None)
    stats.update(changes)
    return {PAY: current, FACT: fact, KPI: kpis}, bad, transitions, stats


def test(spark, run):
    folder = ROOT / "data" / "generated" / run
    first = read_batch(spark, (folder / "batch1").as_posix() + "/", run)
    old, _, _ = prepare(first)
    old[FACT], old[KPI], _ = build(spark, old)
    incoming = read_batch(spark, (folder / "batch2").as_posix() + "/", run, "batch2")
    result, bad, transitions, stats = merge(spark, old, incoming)
    stats.update(validate(result, old["orders"]))
    print("BATCH2", stats, flush=True)
    assert stats["replayed"] == 519 and stats["inserted"] == 10493
    assert stats["facts"] == 99545 and stats["payments"] == 103981
    assert stats["statuses"]["ORPHAN_PAYMENT"] == 104
    assert sum(stats["rejected"].values()) == 208
    assert stats["known_paid"] == "16008872.12"
    assert transitions.count() == stats["affected"]
    assert stats["statuses"] == {"UNPAID_PENDING": 4, "AMOUNT_MISMATCH": 1075,
                                "MATCHED": 98362, "ORPHAN_PAYMENT": 104}
    for frame in bad.values():
        assert not frame.where("logical_batch_id <> 'batch2'").take(1)

    # Replaying into already reconciled state must yield no new payment or transition.
    again, _, changes, replay = merge(spark, {**old, **result}, incoming)
    assert changes is None and replay["inserted"] == 0
    assert again[PAY].count() == result[PAY].count()
    for key in (FACT, KPI):
        assert again[key] is result[key]
    # An independent full aggregation is an oracle only in this offline test.
    # Compare every order and group, since equal grand totals could hide swapped values.
    rebuilt_fact, rebuilt_kpis, _ = build(spark, {**{k: old[k] for k in first}, PAY: result[PAY]})
    for name, rebuilt in [(FACT, rebuilt_fact), (KPI, rebuilt_kpis)]:
        actual = result[name].select(*rebuilt.columns)
        assert actual.count() == rebuilt.count()
        assert not actual.exceptAll(rebuilt).take(1)
    print("PASS: Batch 2 reconciliation and no-op replay")


if __name__ == "__main__":
    session = (SparkSession.builder.master("local[2]").appName("CheckBatch2")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.ansi.enabled", "true")
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        test(session, sys.argv[1])
    finally:
        session.stop()
