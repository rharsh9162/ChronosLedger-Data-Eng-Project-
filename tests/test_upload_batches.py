import json
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.upload_batches import check, upload


# Replace the CLI process so no profile, AWS account or network is needed.
@patch("scripts.upload_batches.subprocess.run")
class UploadTests(unittest.TestCase):
    def test_check_is_read_only(self, run):
        blocks = dict.fromkeys(["BlockPublicAcls", "IgnorePublicAcls",
                                "BlockPublicPolicy", "RestrictPublicBuckets"], True)
        responses = {
            "describe-stacks": {"Stacks": [{
                "StackStatus": "CREATE_COMPLETE", "StackId": "arn:aws:cloudformation:test:123:stack/x",
                "Outputs": [{"OutputKey": "DataBucketName", "OutputValue": "test-bucket"}],
            }]},
            "get-public-access-block": {"PublicAccessBlockConfiguration": blocks},
            "get-bucket-encryption": {"ServerSideEncryptionConfiguration": {
                "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}},
            "get-bucket-lifecycle-configuration": {"Rules": [
                {"Status": "Enabled", "Prefix": "bronze/", "Expiration": {"Days": 30}}]},
        }

        def reply(command, **kwargs):
            self.assertEqual(command[0], "aws")
            self.assertTrue(kwargs["check"])
            self.assertIn("lab", command)
            return subprocess.CompletedProcess(command, 0, json.dumps(responses[command[2]]))

        run.side_effect = reply
        self.assertEqual(check("lab"), ["--bucket", "test-bucket", "--expected-bucket-owner", "123"])
        self.assertEqual([c.args[0][2] for c in run.call_args_list], list(responses))
        blocks["BlockPublicPolicy"] = False
        with self.assertRaises(ValueError):
            check("lab")

    def test_failed_upload_stops_before_manifest(self, run):
        # A failed first CSV must prevent publication of the ready marker.
        run.side_effect = subprocess.CalledProcessError(1, "aws")
        files = [(Path("my folder") / key, key) for key in ("orders.csv", "manifest.json")]
        with self.assertRaises(subprocess.CalledProcessError):
            upload("lab", ["--bucket", "test-bucket"], files)
        self.assertEqual(run.call_count, 1)
        cmd = run.call_args.args[0]
        self.assertEqual(cmd[:3], ["aws", "s3api", "put-object"])
        self.assertEqual(cmd[cmd.index("--body") + 1], str(files[0][0]))
        self.assertEqual(cmd[cmd.index("--if-none-match") + 1], "*")
