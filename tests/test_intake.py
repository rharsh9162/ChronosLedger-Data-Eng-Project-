"""Run the same inline Python that CloudFormation packages for Lambda."""

import json
import os
import sys
from pathlib import Path
from textwrap import dedent
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
template = (ROOT / "infra/intake.yaml").read_text(encoding="utf-8")
# Only load our repository's trusted inline source. No AWS client or YAML dependency.
source = template.split("ZipFile: |\n", 1)[1].split("\nOutputs:", 1)[0]
module = {}
exec(compile(dedent(source), "index.py", "exec"), module)
handler = module["handler"]


@patch.dict(os.environ, DATA_BUCKET="sample-bucket")
class IntakeTests(unittest.TestCase):
    def setUp(self):
        # Start each test with the same event learners paste into the console.
        sample = (ROOT / "examples/sqs_event.json").read_text(encoding="utf-8")
        self.event = json.loads(sample.replace("REPLACE_BUCKET", "sample-bucket"))
        self.message = self.event["Records"][0]
        self.body = json.loads(self.message["body"])
        # Substitute only the Wrangler boundary. No account or layer needed locally.
        self.s3 = Mock()
        self.enterContext(patch.dict(sys.modules, awswrangler=Mock(s3=self.s3)))
        self.run_id = "0123456789abcdef0123456789abcdef"
        self.prefix = f"s3://sample-bucket/bronze/batch1/run={self.run_id}/"
        self.doc = {
            "schema_version": 1, "logical_batch_id": "batch1", "run_id": self.run_id,
            "files": {"orders.csv": 3, "customers.csv": 2, "order_items.csv": 4,
                      "order_payments.csv": 2},
        }
        self.paths = [self.prefix + name for name in self.doc["files"]]
        self.paths.append(self.prefix + "manifest.json")
        self.s3.list_objects.return_value = self.paths
        self.s3.download.side_effect = self.download

    def download(self, path, local_file, use_threads):
        self.assertEqual(path, self.prefix + "manifest.json")
        local_file.write(json.dumps(self.doc).encode())

    def test_decodes_console_sample(self):
        expected = {"runs": [{"status": "ready", "run_id": self.run_id, "expected_rows": 11}]}
        self.assertEqual(handler(self.event, None), expected)
        self.s3.list_objects.assert_called_once_with(self.prefix, ignore_empty=True)
        self.assertEqual(handler(self.event, None), expected)

    def trigger(self):
        # Reproduce the ARN and timestamp delivered by SQS without contacting AWS.
        self.enterContext(patch.dict(os.environ, QUEUE_ARN="queue", AUTO_RUN=self.run_id,
            START_AFTER="2026-01-01T00:00:00Z", AUTO_ENABLED="true", WORKFLOW="workflow",
            BASE_SILVER="silver", BASE_GOLD="gold"))
        self.message["eventSourceARN"] = "queue"
        record = self.body["Records"][0]
        record["eventTime"] = "2026-01-02T00:00:00.123Z"
        self.message["body"] = json.dumps(self.body).replace("orders.csv", "manifest.json")
        sdk = Mock()
        self.enterContext(patch.dict(sys.modules, {"botocore.session": sdk}))
        client = sdk.get_session.return_value.create_client.return_value
        client.exceptions.ExecutionAlreadyExists = FileExistsError
        return client.start_execution

    def test_manifest_handoff(self):
        start = self.trigger()
        self.message["body"] = self.message["body"].replace("batch1", "batch2")
        self.assertEqual(handler(self.event, None), {"batch2": "accepted"})
        args = start.call_args.kwargs
        self.assertEqual(args["name"], "auto-batch2-" + self.run_id)
        self.assertEqual(json.loads(args["input"]), dict(batch="batch2", run_id=self.run_id,
                                                        base_silver="silver", base_gold="gold"))
        start.side_effect = FileExistsError()
        self.assertEqual(handler(self.event, None), {"batch2": "already_exists"})
        self.assertEqual(start.call_args.kwargs, args)

    def test_skip_history_and_csv(self):
        start = self.trigger()
        body = self.message["body"]
        for text in [body.replace("2026-01-02", "2025-12-31"), body.replace("manifest.json", "orders.csv")]:
            self.message["body"] = text
            self.assertEqual(handler(self.event, None), {})
        start.assert_not_called()

    def test_unexpected_run_queue_or_disabled(self):
        start = self.trigger()
        for settings in [dict(AUTO_RUN="other"), dict(QUEUE_ARN="other"), dict(AUTO_ENABLED="false")]:
            with patch.dict(os.environ, settings), self.assertRaises(ValueError):
                handler(self.event, None)
        start.assert_not_called()

    def test_handoff_error_propagates_to_sqs(self):
        start = self.trigger()
        start.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            handler(self.event, None)
        self.assertEqual(json.loads(start.call_args.kwargs["input"]), dict(batch="batch1", run_id=self.run_id))

    def test_csv_before_manifest_waits(self):
        self.paths.pop()
        self.assertEqual(handler(self.event, None)["runs"][0]["status"], "waiting")
        self.s3.download.assert_not_called()

    def test_empty_manifest_fails(self):
        self.s3.list_objects.side_effect = [self.paths[:-1], self.paths]
        with self.assertRaisesRegex(ValueError, "empty"):
            handler(self.event, None)

    def test_manifest_event_without_manifest_fails(self):
        self.paths.pop()
        self.message["body"] = self.message["body"].replace("orders.csv", "manifest.json")
        with self.assertRaisesRegex(ValueError, "Manifest"):
            handler(self.event, None)

    def test_missing_or_zero_byte_csv_fails(self):
        self.paths[0] = self.prefix + "nested/orders.csv"
        with self.assertRaisesRegex(ValueError, "orders.csv"):
            handler(self.event, None)

    def test_invalid_manifest_fails(self):
        for change in ({"schema_version": True}, {"logical_batch_id": "batch2"},
                       {"run_id": "wrong"}, {"files": {}},
                       {"files": {**self.doc["files"], "orders.csv": -1}}):
            with self.subTest(change=change), patch.dict(self.doc, change), self.assertRaises(ValueError):
                handler(self.event, None)

    def test_denied_read_is_not_waiting(self):
        self.s3.download.side_effect = PermissionError()
        with self.assertRaises(PermissionError):
            handler(self.event, None)

    def test_setup_event(self):
        self.message["body"] = json.dumps({
            "Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "sample-bucket"
        })
        self.assertEqual(handler(self.event, None), {"status": "test"})

    def test_workflow_batch1(self):
        result = handler({"batch": "batch1", "run_id": self.run_id}, None)
        self.assertEqual((result["status"], result["base_silver"]), ("ready", "none"))

    def test_workflow_batch2_no_customers(self):
        self.prefix = self.prefix.replace("batch1", "batch2")
        self.doc["logical_batch_id"] = "batch2"
        del self.doc["files"]["customers.csv"]
        self.s3.list_objects.return_value = [self.prefix + f for f in [*self.doc["files"], "manifest.json"]]
        request = dict(batch="batch2", run_id=self.run_id, base_silver="jr_" + "a"*64,
                       base_gold="jr_" + "b"*64)
        result = handler(request, None)
        self.assertEqual(result, dict(request, status="ready", expected_rows=9))

    def test_workflow_rejects_missing_lineage(self):
        with self.assertRaises((ValueError, KeyError)):
            handler({"batch": "batch2", "run_id": self.run_id}, None)
        self.s3.list_objects.assert_not_called()

    def test_rejects_unexpected_notifications(self):
        original = self.message["body"]
        for old, new in [("sample-bucket", "wrong"), ("bronze/", "silver/"),
                         ("ObjectCreated", "ObjectRemoved"), ("aws:s3", "other"),
                         ("batch1", "batch2"), ("orders.csv", "extra.csv")]:
            with self.subTest(old=old), self.assertRaises(ValueError):
                self.message["body"] = original.replace(old, new)
                handler(self.event, None)

    def test_invalid_body_fails_invocation(self):
        for body in ["invalid", '{"Records": []}']:
            with self.assertRaises(ValueError):
                self.message["body"] = body
                handler(self.event, None)

    def test_multiple_s3_records_in_one_message(self):
        # Two object notifications can share the same SQS envelope.
        second = json.loads(self.message["body"].replace("orders.csv", "manifest.json"))
        self.body["Records"].extend(second["Records"])
        self.message["body"] = json.dumps(self.body)
        result = handler(self.event, None)
        self.assertEqual(len(result["runs"]), 1)
        self.assertEqual(result["runs"][0]["status"], "ready")
        self.s3.download.assert_called_once()
