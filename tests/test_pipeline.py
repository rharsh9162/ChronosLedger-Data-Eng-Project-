"""Offline contracts for the two shared jobs. No AWS or Spark dependency."""

import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = json.loads((ROOT / "infra/workflow.json").read_text())
STATES = WORKFLOW["Resources"]["BatchWorkflow"]["Properties"]["Definition"]["States"]


class PipelineTests(unittest.TestCase):
    def test_two_jobs_wait_for_completion(self):
        tasks = [s for s in STATES.values() if "glue:startJobRun" in str(s.get("Resource"))]
        self.assertEqual(len(tasks), 2)
        for task in tasks:
            self.assertTrue(task["Resource"].endswith(".sync"))
            self.assertEqual(task["Parameters"]["Arguments"]["--BATCH.$"], "$.batch")
            self.assertTrue(task["Catch"])
        self.assertEqual(STATES["RunSilver"]["Parameters"]["Arguments"]["--MODE"], "silver")

    def test_silver_output_drives_gold(self):
        for field in ("Id", "JobRunId"):
            step = STATES["Use" + field]
            self.assertEqual(step["InputPath"], "$.silver." + field)
            self.assertEqual(step["ResultPath"], "$.silver_attempt")
            self.assertEqual(step["Next"], "RunGold")
        self.assertEqual(STATES["RunGold"]["Parameters"]["Arguments"]["--SILVER_ATTEMPT.$"],
                         "$.silver_attempt")
        self.assertEqual(STATES["SilverRunId"]["Default"], "MissingRunId")

    def test_job_names_and_argument_precedence(self):
        for layer, stack in [("Silver", "glue"), ("Gold", "gold")]:
            template = (ROOT / f"infra/{stack}.yaml").read_text()
            self.assertIn("Name: !Sub '${AWS::StackName}-batch1'", template)
            self.assertEqual(WORKFLOW["Parameters"][layer + "JobName"]["Default"],
                             f"chronosledger-dev-{stack}-batch1")
            fixed = template.split("NonOverridableArguments:")[1]
            for key in STATES["Run" + layer]["Parameters"]["Arguments"]:
                self.assertNotIn(key.removesuffix(".$"), fixed)
