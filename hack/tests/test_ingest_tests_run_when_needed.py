"""Which changes the ingest's tests may be left out for (.github/workflows/ingest-tests.yaml, step `what`). The
step itself is run here, on a small repository, as GitHub runs it on a pull request merged into main."""

from __future__ import annotations

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
JOB = yaml.safe_load((ROOT / ".github/workflows/ingest-tests.yaml").read_text())["jobs"]["tests"]
(WHAT,) = [step for step in JOB["steps"] if step.get("id") == "what"]


def needed(*changed: str, event: str = "pull_request") -> bool:
    with tempfile.TemporaryDirectory() as folder:
        repo, output = Path(folder, "repo"), Path(folder, "output")
        repo.mkdir()
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.org", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", "init", "-q", str(repo)], check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "main"], check=True)
        for name in changed:
            path = repo / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("changed")
        subprocess.run([*git, "add", "-A"], check=True)
        subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "the pull request, merged"], check=True)
        subprocess.run(
            ["bash", "-e", "-c", WHAT["run"]], cwd=repo, check=True, stdout=subprocess.DEVNULL,
            env={"PATH": os.environ["PATH"], **WHAT["env"], "GITHUB_EVENT_NAME": event, "GITHUB_OUTPUT": str(output)},
        )
        return output.read_text() == "needed=true\n"


DIGEST = "envs/prod/orchestration/values.yaml"


class WhenTheIngestsTestsRun(unittest.TestCase):
    def test_not_for_a_digest_text_or_a_charts_version(self):
        self.assertFalse(needed(DIGEST))
        self.assertFalse(needed(DIGEST, "docs/runbooks/ml-extraction.md", "AGENTS.md", "envs/prod/orchestration/Chart.lock"))

    def test_for_everything_they_read_and_whatever_nobody_has_thought_of(self):
        for name in (
            "ingest/src/alice_ingest/events.py", "ingest/requirements.lock", "ingest/README.md", "hack/seed-fixture.sh",
            "tools/extract_training_data.py", "envs/prod/orchestration/templates/ingest-cronworkflows.yaml",
            ".github/workflows/ingest-tests.yaml", "something/new.txt",
        ):
            self.assertTrue(needed(name), name)
            self.assertTrue(needed(DIGEST, name), name)  # one is enough

    def test_the_ingests_tests_read_nothing_that_is_left_out(self):
        left_out = re.compile(r"""values[\w-]*\.yaml|Chart\.(yaml|lock)|["']docs["']|AGENTS\.md""")
        for path in (ROOT / "ingest/tests").rglob("*.py"):
            self.assertIsNone(left_out.search(path.read_text()), path)

    def test_when_in_doubt(self):
        self.assertTrue(needed())  # nothing changed: something is odd
        self.assertTrue(needed(DIGEST, event="push"))  # main is always tested

    def test_the_job_always_starts_and_every_long_step_asks(self):
        self.assertNotIn("if", JOB)
        after = JOB["steps"][JOB["steps"].index(WHAT) + 1:]
        self.assertTrue(after)
        for step in after:
            self.assertEqual(step.get("if"), "steps.what.outputs.needed == 'true'", step)


if __name__ == "__main__":
    unittest.main()
