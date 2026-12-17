"""Check the Silver report -> Gold reader contract with an in-memory Spark boundary."""

import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from src import schemas


def load_job(name):
    path = Path(__file__).resolve().parents[1] / "glue" / (name + ".py")
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"pyspark.sql": MagicMock(), "schemas": schemas}):
        spec.loader.exec_module(module)
    return module


silver, gold = load_job("silver"), load_job("gold")


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.spark = MagicMock()
        self.reports = {
            "silver/batch1/run=r/attempt=s": {
                "run_id": "r", "attempt": "s", "tables": {t: {"silver": 1} for t in schemas.KEYS}},
            "gold/batch1/run=r/attempt=g": {
                "run_id": "r", "silver_attempt": "s", "gold_attempt": "g",
                "fact_rows": 1, "kpi_rows": 1},
        }

        def read_report(path):
            report = self.reports[path.split("/control/")[1].split("/verified")[0]]
            return SimpleNamespace(take=lambda n: [SimpleNamespace(value=json.dumps(report))])

        self.spark.read.text.side_effect = read_report
        self.spark.read.parquet.return_value.count.return_value = 1
        self.spark.read.parquet.return_value.cache.return_value.count.return_value = 1
        self.spark.read.parquet.return_value.cache.return_value.distinct.return_value.count.return_value = 1

    def test_broken_predecessor_blocks_silver(self):
        self.reports["gold/batch1/run=r/attempt=g"]["silver_attempt"] = "other"
        with self.assertRaisesRegex(ValueError, "matching"):
            silver.incremental(self.spark, "bucket", "r", "new", {}, "s", "g")
        self.spark.read.parquet.assert_not_called()

    def test_gold_loads_persisted_ids_and_matching_payments(self):
        current, ids = MagicMock(), MagicMock()
        current.count.return_value = ids.count.return_value = 1
        with patch.object(silver, "merge_payments", return_value=(
                current, {}, ids, {"rejected": {gold.PAY: 0}})):
            silver.incremental(self.spark, "bucket", "r", "new", {gold.PAY: current}, "s", "g")
        marker = json.loads(self.spark.createDataFrame.call_args.args[0][0][0])
        self.assertEqual(marker["attempt"], "new")
        self.assertEqual(marker["batch"], "batch2")
        # Gold runs separately and receives only the marker plus the exact source path.
        source = "batch2/run=r/attempt=new"
        with patch.object(gold, "reconcile", return_value=(MagicMock(), MagicMock(), None, {})), \
                patch.object(gold, "validate", return_value={"facts": 1, "kpis": 1}):
            gold.load_increment(self.spark, "s3://bucket", "r", source, marker)
        calls = [call.args[0] for call in self.spark.read.parquet.call_args_list]
        self.assertIn("s3://bucket/silver/" + source + "/order_payments/", calls)
        self.assertIn("s3://bucket/control/silver/" + source + "/affected/", calls)
