import unittest
from pathlib import Path
from unittest.mock import Mock

from scripts.upload_batches import check, upload


# These mocks replace Boto3 clients. No AWS profile, bucket or network is needed.
class UploadTests(unittest.TestCase):
    def test_check_is_read_only(self):
        session = Mock()
        client = session.client.return_value
        client.describe_stacks.return_value = {"Stacks": [{
            "StackStatus": "CREATE_COMPLETE", "StackId": "arn:aws:cloudformation:test:123:stack/x",
            "Outputs": [{"OutputKey": "DataBucketName", "OutputValue": "test-bucket"}],
        }]}
        blocks = dict.fromkeys(["BlockPublicAcls", "IgnorePublicAcls",
                                "BlockPublicPolicy", "RestrictPublicBuckets"], True)
        client.get_public_access_block.return_value = {"PublicAccessBlockConfiguration": blocks}
        client.get_bucket_encryption.return_value = {"ServerSideEncryptionConfiguration": {
            "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}}
        client.get_bucket_lifecycle_configuration.return_value = {"Rules": [
            {"Status": "Enabled", "Prefix": "bronze/", "Expiration": {"Days": 30}}]}
        _, target = check(session)
        self.assertEqual(target, {"Bucket": "test-bucket", "ExpectedBucketOwner": "123"})
        blocks["BlockPublicPolicy"] = False
        with self.assertRaises(ValueError):
            check(session)
        client.put_object.assert_not_called()

    def test_failed_upload_stops_before_manifest(self):
        client = Mock()
        # Simulate a failed first CSV. Publishing the manifest would signal false readiness.
        client.put_object.side_effect = OSError("interrupted")
        files = [(Path(__file__), key) for key in ("orders.csv", "manifest.json")]
        with self.assertRaises(OSError):
            upload(client, {"Bucket": "test-bucket"}, files)
        self.assertEqual(client.put_object.call_count, 1)
        self.assertEqual(client.put_object.call_args.kwargs["IfNoneMatch"], "*")
