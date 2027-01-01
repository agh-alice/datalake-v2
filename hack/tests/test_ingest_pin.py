"""hack/check-ingest-pin.sh: is the pinned ingest image built from the code of HEAD?
On a repository of the test's own, with a stand-in for curl as the registry.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

import _render as r

PINNED, PLATFORM, CONFIG = ("sha256:" + c * 64 for c in "abc")
OWN = "sha256:" + "e" * 64
IMAGE_INPUTS = ("ingest/src/alice_ingest/pipeline.py", "ingest/Dockerfile", "ingest/pyproject.toml", "ingest/requirements.lock")

CURL = r"""#!/bin/bash
# Stand-in for curl: the registry, from files in $STUB. The URL is the last argument.
url="${!#}"
echo "$url" >> "$STUB/calls"
[ -e "$STUB/down" ] && { echo "curl: (22) The requested URL returned error: 503" >&2; exit 22; }
case "$url" in
  https://ghcr.io/token?*) echo '{"token": "t"}' ;;
  *) cat "$STUB/${url##*/}" ;;
esac
"""


class Pin(unittest.TestCase):
    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        self.write("hack/check-ingest-pin.sh", (r.REPO_ROOT / "hack" / "check-ingest-pin.sh").read_text())
        self.write("envs/prod/orchestration/values.yaml", f'images:\n  ingest: "ghcr.io/org/ingest@{PINNED}"\n')
        for path in IMAGE_INPUTS:
            self.write(path, "as built\n")
        self.write(".gitignore", "stub/\n")  # the stand-in is not part of the repository
        self.git("init", "-q")
        self.built = self.commit()
        self.stub = self.tree / "stub"
        self.write("stub/curl", CURL)
        (self.stub / "curl").chmod(0o755)
        # As the build pushes it: an index, with the provenance beside the image.
        self.answer(PINNED, {"manifests": [
            {"digest": PLATFORM, "platform": {"os": "linux", "architecture": "amd64"}},
            {"digest": "sha256:" + "d" * 64, "platform": {"os": "unknown", "architecture": "unknown"}},
        ]})
        self.answer(PLATFORM, {"config": {"digest": CONFIG}})
        self.labelled(self.built)

    def write(self, path, text):
        (self.tree / path).parent.mkdir(parents=True, exist_ok=True)
        (self.tree / path).write_text(text)

    def git(self, *args):
        env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull}
        who = ("-c", "user.name=test", "-c", "user.email=test@example.org")
        return subprocess.run(["git", *who, *args], cwd=self.tree, env=env, capture_output=True, text=True, check=True).stdout.strip()

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "x")
        return self.git("rev-parse", "HEAD")

    def answer(self, digest, document):
        self.write(f"stub/{digest}", json.dumps(document))

    def labelled(self, revision):
        labels = {"org.opencontainers.image.revision": revision} if revision else None
        self.answer(CONFIG, {"config": {"Labels": labels}})

    def check(self, *args, **env):
        base = {k: v for k, v in os.environ.items() if k != "GITHUB_ACTIONS"}  # set in CI
        run = subprocess.run(
            ["bash", "hack/check-ingest-pin.sh", *args], cwd=self.tree, capture_output=True, text=True,
            env={**base, "PATH": f"{self.stub}:{os.environ['PATH']}", "STUB": str(self.stub), **env},
        )
        return run.returncode, run.stdout

    def test_the_same_code(self):
        # What is not in the image may differ: the tests, and the rest of the repository.
        self.write("ingest/tests/test_new.py", "new\n")
        self.write("envs/other.yaml", "new\n")
        self.commit()
        code, out = self.check()
        self.assertEqual(code, 0, out)
        self.assertIn(f"has the ingest code of HEAD (built from {self.built[:7]})", out)

    def test_a_change_of_anything_in_the_image_is_said(self):
        for path in IMAGE_INPUTS:
            with self.subTest(path):
                self.write(path, "changed\n")
                self.commit()
                code, out = self.check()
                self.assertEqual(code, 1, out)
                self.assertIn(f"since then this changed: {path} --", out)
                self.write(path, "as built\n")
                self.commit()

    def test_an_image_without_the_label_is_a_warning_only(self):
        self.labelled(None)
        code, out = self.check()
        self.assertEqual(code, 0, out)
        self.assertIn("not checked", out)

    def test_what_cannot_be_told_is_not_called_current(self):
        self.labelled("0" * 40)
        code, out = self.check()
        self.assertEqual(code, 1, out)
        self.assertIn("this clone does not have", out)
        (self.stub / "down").touch()
        code, out = self.check()
        self.assertEqual(code, 1, out)
        self.assertIn("cannot read", out)

    def test_on_github_it_is_a_warning_of_the_run(self):
        self.labelled(None)
        self.assertTrue(self.check(GITHUB_ACTIONS="true")[1].startswith("::warning::"))
        self.assertTrue(self.check()[1].startswith("check-ingest-pin:"))

    def pin(self, nightly_held: str | None = None, sitesonar: bool = True):
        """The values with Site Sonar's image pinned too, built from the same commit."""
        held = f'ingestHeldUntil: "{nightly_held}"\n' if nightly_held else ""
        own = f'  ingestSitesonar: "ghcr.io/org/ingest@{OWN}"\n' if sitesonar else '  ingestSitesonar: ""\n'
        self.write("envs/prod/orchestration/values.yaml", f'images:\n  ingest: "ghcr.io/org/ingest@{PINNED}"\n{own}{held}')
        self.answer(OWN, {"config": {"digest": CONFIG}})

    def test_site_sonars_image_not_pinned_is_said(self):
        self.pin(sitesonar=False)
        code, out = self.check()
        self.assertEqual(code, 0, out)
        self.assertIn("images.ingestSitesonar is not pinned", out)

    def test_both_images_are_checked(self):
        self.pin()
        code, out = self.check()
        self.assertEqual(code, 0, out)
        self.assertIn("images.ingest has the ingest code of HEAD", out)
        self.assertIn("images.ingestSitesonar has the ingest code of HEAD", out)

    def test_a_change_of_site_sonars_modules_concerns_its_image_only(self):
        self.pin()
        for path in ("ingest/src/alice_ingest/sitesonar.py", "ingest/src/alice_ingest/sitesonar_fields.py"):
            self.write(path, "changed\n")
        self.commit()
        code, out = self.check()
        self.assertEqual(code, 1, out)
        self.assertIn("images.ingest has the ingest code of HEAD", out)
        self.assertIn("images.ingestSitesonar is built from", out)

    def test_the_nightlys_image_can_be_held_back_until_a_day(self):
        self.write("ingest/src/alice_ingest/pipeline.py", "changed\n")
        self.commit()
        self.pin(nightly_held="2999-01-01", sitesonar=False)
        code, out = self.check()
        self.assertEqual(code, 0, out)
        self.assertIn("images.ingest is held back until 2999-01-01 on purpose", out)
        self.assertIn("ingest/src/alice_ingest/pipeline.py", out)
        self.assertTrue(self.check(GITHUB_ACTIONS="true")[1].startswith("::notice::"))
        self.pin(nightly_held="2000-01-01", sitesonar=False)  # the day has passed
        code, out = self.check()
        self.assertEqual(code, 1, out)
        self.assertIn("pin the digest", out)

    def has_the_list(self, **env):
        return self.check("--sitesonar-has-the-list", **env)

    def with_the_list(self) -> str:
        self.write("ingest/src/alice_ingest/sitesonar_fields.py", "the list\n")
        return self.commit()

    def test_a_pinned_site_sonar_image_has_to_be_built_with_the_list(self):
        self.pin(sitesonar=False)
        self.assertEqual(self.has_the_list()[0], 0)  # nothing is pinned
        self.pin()  # built from the first commit, which has no list
        self.with_the_list()  # HEAD having it says nothing about the image
        code, out = self.has_the_list()
        self.assertEqual(code, 1, out)
        self.assertIn("has no sitesonar_fields.py", out)
        self.labelled(self.git("rev-parse", "HEAD"))
        code, out = self.has_the_list()
        self.assertEqual(code, 0, out)

    def test_an_image_that_cannot_be_told_about_is_refused(self):
        self.with_the_list()
        self.pin()
        for labelled, said in ((None, "does not say which commit"), ("0" * 40, "this clone does not have")):
            self.labelled(labelled)
            code, out = self.has_the_list()
            self.assertEqual(code, 1, out)
            self.assertIn(said, out)
        (self.stub / "down").touch()
        code, out = self.has_the_list()
        self.assertEqual(code, 1, out)
        self.assertIn("cannot read", out)

    def test_pull_requests_ask_it_and_it_blocks(self):
        workflow = yaml.safe_load((r.REPO_ROOT / ".github" / "workflows" / "lint.yaml").read_text())
        job = workflow["jobs"]["lint"]  # a required check of main
        self.assertNotIn("if", job)
        runs = [step["run"].strip() for step in job["steps"] if "run" in step]
        self.assertIn("hack/check-ingest-pin.sh --sitesonar-has-the-list", runs)  # and no `|| true`
        (checkout,) = [step for step in job["steps"] if step.get("uses", "").startswith("actions/checkout@")]
        self.assertEqual(checkout["with"]["fetch-depth"], 0)  # or the image's commit is not there

    def test_the_build_sets_the_label_that_is_read(self):
        workflow = (r.REPO_ROOT / ".github" / "workflows" / "ingest-image.yaml").read_text()
        self.assertIn("labels: org.opencontainers.image.revision=${{ github.sha }}", workflow)


if __name__ == "__main__":
    unittest.main()
