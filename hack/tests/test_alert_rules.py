"""promtool unit tests for the orchestration tier's alert rules.

Renders envs/prod/orchestration exactly as production does, extracts every
PrometheusRule rule with its expression, `for` and labels untouched
(annotations are stripped: they are prose, and promtool would otherwise
require every test to restate them), and runs `promtool test rules` against
hack/tests/alert-rules/*.test.yaml.

promtool is a separate binary. Locally the test skips when it is absent;
CI sets REQUIRE_PROMTOOL=1 so a missing promtool fails rather than passing
silently (.github/workflows/lint.yaml installs a pinned, checksummed one).
"""
from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

from _render import of_kind, render_env

TESTS_DIR = Path(__file__).resolve().parent / "alert-rules"


def production_rule_groups(chart: str) -> list[dict]:
    groups = []
    for rule_obj in of_kind(render_env("prod", chart), "PrometheusRule"):
        for group in rule_obj["spec"]["groups"]:
            rules = []
            for rule in group["rules"]:
                kept = {k: v for k, v in rule.items() if k != "annotations"}
                rules.append(kept)
            groups.append({"name": group["name"], "rules": rules})
    return groups


class AlertRuleUnitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.promtool = shutil.which("promtool")
        if self.promtool is None:
            if os.environ.get("REQUIRE_PROMTOOL") == "1":
                self.fail("promtool not on PATH but REQUIRE_PROMTOOL=1")
            self.skipTest("promtool not on PATH (CI installs it; set REQUIRE_PROMTOOL=1 to make this fatal)")

    def test_workflow_failure_alerts(self) -> None:
        groups = production_rule_groups("orchestration")
        self.assertTrue(groups, "orchestration rendered no PrometheusRule groups")
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "workflow-failure.test.yaml", Path(tmp, "workflow-failure.test.yaml"))
            check = subprocess.run([self.promtool, "check", "rules", "rules.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
            test = subprocess.run([self.promtool, "test", "rules", "workflow-failure.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)


if __name__ == "__main__":
    unittest.main()
