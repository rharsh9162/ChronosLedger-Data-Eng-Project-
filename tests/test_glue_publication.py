"""Exercise publication control flow without importing a local Spark runtime."""

import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch

from src import schemas


# Only the separate check_spark.py integration test needs a JVM.
path = Path(__file__).resolve().parents[1] / "glue" / "batch1_silver.py"
spec = importlib.util.spec_from_file_location("batch1_silver", path)
job = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"pyspark.sql": MagicMock(), "schemas": schemas}):
    spec.loader.exec_module(job)


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.spark = MagicMock()
        self.good = MagicMock()
        self.bad = MagicMock()
        self.stats = {"order_payments": {"silver": 3, "rejected": 1, "duplicates": 0}}
        self.args = (self.spark, "sample", "run1", "attempt1",
                     {"order_payments": self.good}, {"order_payments": self.bad}, self.stats)

    def test_reports_only_after_matching_readback(self):
        self.spark.read.parquet.return_value.count.side_effect = [3, 1]
        job.publish(*self.args)
        self.good.coalesce.return_value.write.mode.return_value.partitionBy.assert_called_once_with(
            "year", "month")
        paths = [call.args[0] for call in self.spark.read.parquet.call_args_list]
        suffix = "batch1/run=run1/attempt=attempt1/order_payments"
        self.assertEqual(paths, ["s3://sample/silver/" + suffix, "s3://sample/quarantine/" + suffix])
        marker = self.spark.createDataFrame.return_value.coalesce.return_value.write.text
        marker.assert_called_once_with("s3://sample/control/silver/batch1/run=run1/attempt=attempt1/verified")

    def test_partial_snapshot_gets_no_report(self):
        for counts in ([2], [3, 0]):
            self.spark.read.parquet.return_value.count.side_effect = counts
            with self.assertRaisesRegex(ValueError, "read-back failed"):
                job.publish(*self.args)
            self.spark.createDataFrame.assert_not_called()

    def test_manifest_count_mismatch_blocks_run(self):
        import json

        doc = {"schema_version": 1, "logical_batch_id": "batch1", "run_id": "run1",
               "files": {name + ".csv": 3 for name in schemas.KEYS}}
        self.spark.read.text.return_value.first.return_value.value = json.dumps(doc)
        raw = self.spark.read.csv.return_value
        raw.columns = schemas.KEYS["orders"] + schemas.ATTRIBUTES["orders"] + schemas.DATES["orders"]
        raw.rdd.getNumPartitions.return_value = 1
        raw.withColumn.return_value.cache.return_value.count.return_value = 2
        with self.assertRaisesRegex(ValueError, "orders: expected 3, got 2"):
            job.read_batch(self.spark, "s3://sample/bronze/", "run1")
