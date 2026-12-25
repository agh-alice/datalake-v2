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

from _render import ENVIRONMENTS, of_kind, render

TESTS_DIR = Path(__file__).resolve().parent / "alert-rules"


# The series in the test files carry these names. A recovery gives a database another one
# (hack/recover_database.py); test_cluster_names.py checks that the selectors follow.
FIRST_NAMES = {"storage": ("landingDb.name=landing", "lakekeeperDb.name=catalog")}


def production_rule_groups(chart: str, env: str = "prod", keep_annotations: bool = False, sets: tuple[str, ...] = ()) -> list[dict]:
    groups = []
    for rule_obj in of_kind(render(chart, tuple(ENVIRONMENTS[env][chart]), FIRST_NAMES.get(chart, ()) + sets), "PrometheusRule"):
        for group in rule_obj["spec"].get("groups", []):
            rules = []
            for rule in group["rules"]:
                kept = {k: v for k, v in rule.items() if keep_annotations or k != "annotations"}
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

    def test_grid_certificate_alerts(self) -> None:
        """The MLClient certificate-expiry watch, in its enabled state
        (`prod+mlclient`): 31 days quiet, 29 days warning, 6 days critical,
        an absent or erroring exporter alerts. The full rules, annotations
        included, must also pass `promtool check rules` (Prometheus template
        syntax in the descriptions)."""
        groups = production_rule_groups("orchestration", "prod+mlclient")
        names = {r["alert"] for g in groups for r in g["rules"] if "alert" in r}
        self.assertTrue({"GridCertificateExpiresInAMonth", "GridCertificateExpiresInAWeek",
                         "GridCertificateReadErrors", "GridCertificateNotMonitored"} <= names, names)
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "grid-certificate.test.yaml", Path(tmp, "grid-certificate.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "grid-certificate.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)
            full = production_rule_groups("orchestration", "prod+mlclient", keep_annotations=True)
            Path(tmp, "full.yaml").write_text(yaml.safe_dump({"groups": full}, sort_keys=False))
            check = subprocess.run([self.promtool, "check", "rules", "full.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(check.returncode, 0, check.stdout + check.stderr)

    def test_schedules_that_have_stopped(self) -> None:
        groups = production_rule_groups("orchestration", sets=("ingest.sitesonarSuspended=false",))
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "not-triggered.test.yaml", Path(tmp, "not-triggered.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "not-triggered.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)
        # Suspended, as it is now, nobody waits for it.
        names = {rule["alert"] for group in production_rule_groups("orchestration") for rule in group["rules"]}
        self.assertNotIn("SiteSonarStale", names)

    def test_disk_forecast(self) -> None:
        groups = production_rule_groups("storage")
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "disk-forecast.test.yaml", Path(tmp, "disk-forecast.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "disk-forecast.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)

    def test_landing_writes_alert(self) -> None:
        """A collector that hangs while its pod stays Running is noticed."""
        groups = production_rule_groups("storage", sets=("fetcher.enabled=false",))  # with it: the test below
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "landing-writes.test.yaml", Path(tmp, "landing-writes.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "landing-writes.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)

    def test_landing_writes_alert_beside_the_job_details_fetcher(self) -> None:
        """The fetcher writes as many rows as the alert's threshold: a hanging collector has to show all the same."""
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": production_rule_groups("storage", "prod+fetcher")}, sort_keys=False))
            shutil.copy(TESTS_DIR / "landing-writes-fetcher.test.yaml", Path(tmp, "test.yaml"))
            result = subprocess.run([self.promtool, "test", "rules", "test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_job_details_alerts(self) -> None:
        """The job details fetcher's own, in the state where it is switched on; with annotations, whose templates count, too."""
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": production_rule_groups("orchestration", "prod+fetcher")}, sort_keys=False))
            Path(tmp, "full.yaml").write_text(yaml.safe_dump({"groups": production_rule_groups("orchestration", "prod+fetcher", keep_annotations=True)}, sort_keys=False))
            shutil.copy(TESTS_DIR / "job-details.test.yaml", Path(tmp, "job-details.test.yaml"))
            for command in (["check", "rules", "full.yaml"], ["test", "rules", "job-details.test.yaml"]):
                result = subprocess.run([self.promtool, *command], cwd=tmp, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
