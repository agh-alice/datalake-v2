"""promtool unit tests for the orchestration tier's alert rules.

Renders envs/prod/orchestration exactly as production does, extracts every
PrometheusRule rule with its expression, `for` and labels untouched
(annotations are stripped: they are prose, and promtool would otherwise
require every test to restate them), and runs `promtool test rules` against
hack/tests/alert-rules/*.test.yaml. The alerts of the programs that collect the job
data are tested where they are, in cern-jobs-collector.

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

from _render import ENVIRONMENTS, of_kind, render, values_of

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

    def test_schedules_that_have_stopped(self) -> None:
        groups = production_rule_groups("orchestration")  # all three schedules are on, Site Sonar's too
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "not-triggered.test.yaml", Path(tmp, "not-triggered.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "not-triggered.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)
        # With its schedule off, nobody waits for Site Sonar.
        off = production_rule_groups("orchestration", sets=("ingest.sitesonarSuspended=true",))
        names = {rule["alert"] for group in off for rule in group["rules"]}
        self.assertNotIn("SiteSonarStale", names)

    def test_backup_vaults(self) -> None:
        # Both databases moved to their vaults, as they will be; before that the alerts are not there (test_backup_vaults.py).
        groups = production_rule_groups("storage", sets=("backups.catalog.bucket=alice-platform-vault", "backups.catalog.directory=catalog-x",
                                                         "backups.landing.bucket=alice-datalake-v2-vault-landing",
                                                         "backups.landing.directory=landing-x"))
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "backup-vaults.test.yaml", Path(tmp, "backup-vaults.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "backup-vaults.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)

    def test_disk_forecast(self) -> None:
        groups = production_rule_groups("storage")
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "disk-forecast.test.yaml", Path(tmp, "disk-forecast.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "disk-forecast.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)

    def test_landing_writes_alert(self) -> None:
        """An MLClient that hangs while its pod stays Running is noticed."""
        groups = production_rule_groups("storage", "prod+mlclient")  # beside the fetcher: the test below
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / "landing-writes.test.yaml", Path(tmp, "landing-writes.test.yaml"))
            test = subprocess.run([self.promtool, "test", "rules", "landing-writes.test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(test.returncode, 0, test.stdout + test.stderr)

    def test_landing_writes_alert_beside_the_job_details_fetcher(self) -> None:
        """The fetcher writes as many rows as the alert's threshold: a hanging MLClient has to show all the same."""
        for env in ("prod+fetcher", "prod+mlclient-beside"):
            with tempfile.TemporaryDirectory() as tmp:
                Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": production_rule_groups("storage", env)}, sort_keys=False))
                shutil.copy(TESTS_DIR / "landing-writes-fetcher.test.yaml", Path(tmp, "test.yaml"))
                result = subprocess.run([self.promtool, "test", "rules", "test.yaml"], cwd=tmp, capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, env + result.stdout + result.stderr)

    def test_landing_writes_alert_exists_only_where_mlclient_runs(self) -> None:
        """It counts what MLClient does: without it, it would fire for good."""
        for env in ENVIRONMENTS:
            names = {rule["alert"] for group in production_rule_groups("storage", env) for rule in group["rules"]}
            values = values_of("storage", ENVIRONMENTS[env]["storage"])
            self.assertEqual("LandingWritesStalled" in names, values["mlclient"]["running"], env)
            self.assertEqual("LandingFetchesStalled" in names, values["mlclient"]["enabled"], env)

    def test_landing_fetches_alert_in_production(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": production_rule_groups("storage")}, sort_keys=False))
            shutil.copy(TESTS_DIR / "landing-fetches.test.yaml", Path(tmp, "test.yaml"))
            result = subprocess.run([self.promtool, "test", "rules", "test.yaml"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
