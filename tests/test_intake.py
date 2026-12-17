"""Run the same inline Python that CloudFormation packages for Lambda."""

import json
import os
from pathlib import Path
from textwrap import dedent
import unittest
from unittest.mock import patch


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

    def test_decodes_console_sample(self):
        self.assertEqual(handler(self.event, None), {
            "status": "observed",
            "keys": ["bronze/batch1/run=0123456789abcdef0123456789abcdef/orders.csv"],
        })

    def test_setup_event(self):
        self.message["body"] = json.dumps({
            "Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "sample-bucket"
        })
        self.assertEqual(handler(self.event, None), {"status": "test"})

    def test_rejects_unexpected_notifications(self):
        original = self.message["body"]
        for old, new in [("sample-bucket", "wrong"), ("bronze/", "silver/"),
                         ("ObjectCreated", "ObjectRemoved"), ("aws:s3", "other")]:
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
        self.assertEqual(len(result["keys"]), 2)
        self.assertEqual(result["status"], "observed")
