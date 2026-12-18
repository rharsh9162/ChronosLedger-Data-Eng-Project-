"""Exercise the demo without API calls, delays or writes to the project."""
import json
import unittest
from unittest.mock import patch, Mock
from scripts import final_demo as demo


class DemoTest(unittest.TestCase):
    def test_pair(self):
        base = dict(run_id="run", batch="batch2", base_gold="g1", base_silver="s1")
        result = dict(batch="batch2", run_id="run", silver_attempt="s2", gold_attempt="g2")
        silver = dict(base, attempt="s2")
        demo.check_pair(base, result, silver, result)
        for override in ({"base_gold": "wrong"}, {"attempt": "old"}):
            with self.assertRaises(RuntimeError):
                demo.check_pair(base, result, {**silver, **override}, result)
        with self.assertRaises(RuntimeError):
            demo.check_pair(base, result, silver, {**result, "silver_attempt": "wrong"})

    def test_both_directions(self):
        sql = demo.compare_sql("prior", "fresh")
        for a, b in (("prior", "fresh"), ("fresh", "prior")):
            self.assertIn(f"FROM {a} EXCEPT ALL SELECT * FROM {b}", sql)

    @patch.object(demo, "query")
    @patch.object(demo, "aws")
    def test_only_new_tables(self, aws, query):
        old = dict(Name="baseline", StorageDescriptor={"Location": "s3://bucket/old/",
                    "Columns": [{"Name": "value", "Type": "string"}]}, PartitionKeys=[{"Name": "year"}])
        aws.return_value = dict(TableList=[old])
        demo.publish("bucket", {"baseline": ("demo_new", "new")}, {})
        created = json.loads(aws.call_args.args[-1])
        self.assertEqual(created["StorageDescriptor"]["Location"], "s3://bucket/new/")
        self.assertEqual(created["Name"], "demo_new")
        self.assertEqual(query.call_count, 1)
        aws.return_value = dict(TableList=[old, created])
        with self.assertRaises(RuntimeError):
            demo.publish("bucket", {"baseline": ("demo_new", "other")}, {})

    @patch.object(demo, "EVIDENCE", new_callable=Mock)
    @patch.object(demo, "aws")
    def test_athena_proof(self, aws, evidence):
        aws.side_effect = [{"QueryExecutionId": "q"},
            {"QueryExecution": {"Status": {"State": "SUCCEEDED"}, "StatementType": "DML",
                                "Statistics": {"DataScannedInBytes": 502}}},
            {"ResultSet": {"Rows": [{}, {"Data": [{"VarCharValue": "0"}]}]}}]
        results = {}
        self.assertEqual(demo.query("diff", "SELECT 0", results), [["0"]])
        self.assertEqual(results["diff"]["scanned"], 502)
        self.assertIn(demo.GROUP, aws.call_args_list[0].args)
        evidence.write_text.assert_called_once()

    @patch.object(demo, "aws")
    def test_no_poison_if_busy(self, aws):
        aws.side_effect = [{"QueueUrl": "q"}, {"Attributes": {"RedrivePolicy":
            json.dumps({"deadLetterTargetArn": "d"}), "ApproximateNumberOfMessages": "1"}},
            {"QueueUrl": "d"}, {"Attributes": {}}]
        intake = {"Parameters": [{"ParameterKey": k, "ParameterValue": v} for k, v in
                  dict(EnablePolling="true", AutoRunId="r", BronzeQueueArn="q").items()]}
        with self.assertRaisesRegex(RuntimeError, "busy"):
            demo.queue_test(intake, "b", "r", "arn", {})
        self.assertEqual(aws.call_count, 4)
