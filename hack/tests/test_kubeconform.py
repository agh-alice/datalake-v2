"""hack/lib/kubeconform.sh: a schema that could not be fetched is asked for again, and what Kubernetes would not take is not.
With a kubeconform of our own on the PATH, which writes down how it is called: nothing is fetched here."""

from __future__ import annotations

import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path

import _render as r

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "hack/lib/kubeconform.sh"
NOT_FETCHED = "stdin - Cluster x failed validation: failed downloading schema at https://example.org/x.json: giving up after 3 attempt(s)"


class Validate(unittest.TestCase):
    def validate(self, does: str, arguments: str = "", rendered: str = "kind: Service\n---\nkind: Secret\n"):
        """-> how it ended, and what kubeconform was called with and given, each time. `does`: bash, with $n, the call's number."""
        with tempfile.TemporaryDirectory() as made:
            own = Path(made) / "kubeconform"
            own.write_text(
                f'#!/usr/bin/env bash\nprintf "%s|" "$@" >>{made}/calls; tr "\\n" "~" >>{made}/calls; echo >>{made}/calls\n'
                f"n=$(grep -c . {made}/calls)\n{does}\n"
            )
            own.chmod(0o755)
            ended = subprocess.run(
                ["bash", "-c", f"set -euo pipefail; . {LIB}; cat | validate {arguments}; echo went on"],
                input=rendered,
                capture_output=True,
                text=True,
                env={**os.environ, "PATH": f"{made}:{os.environ['PATH']}", "SCHEMAS": f"{made}/schemas", "SCHEMAS_PAUSE": "0"},
            )
            return ended, (Path(made) / "calls").read_text().splitlines()

    def test_a_schema_that_could_not_be_fetched_is_tried_again(self):
        ended, calls = self.validate(f'if [ "$n" -le 2 ]; then echo "{NOT_FETCHED}"; exit 1; fi; echo Summary')
        self.assertEqual(ended.returncode, 0, ended.stdout + ended.stderr)
        self.assertEqual(len(calls), 3)
        self.assertEqual({call.rsplit("|", 1)[1] for call in calls}, {"kind: Service~---~kind: Secret~"}, "each try has to get all that was rendered")
        self.assertTrue(all("|-cache|" in call for call in calls), calls)

    def test_after_five_tries_it_fails(self):
        ended, calls = self.validate(f'echo "{NOT_FETCHED}"; exit 1')
        self.assertNotEqual(ended.returncode, 0)
        self.assertEqual(len(calls), 5)
        self.assertNotIn("went on", ended.stdout)

    def test_what_kubernetes_would_not_take_fails_at_once(self):
        ended, calls = self.validate('echo "stdin - Service x is invalid: problem validating schema"; exit 1')
        self.assertNotEqual(ended.returncode, 0)
        self.assertEqual(len(calls), 1)
        self.assertIn("is invalid", ended.stdout)

    def test_files_are_given_on_as_they_are(self):
        _, calls = self.validate("true", arguments="one two.yaml")
        self.assertTrue(calls[0].split("|")[-3:-1] == ["one", "two.yaml"], calls)

    def test_each_kind_has_one_place_for_its_schema(self):
        """kubeconform keeps no 404: a first place without a schema would be asked in every run, whatever has been kept."""
        _, calls = self.validate("true")
        self.assertEqual(calls[0].split("|").count("-schema-location"), 1)

    def test_kubernetes_own_groups_are_looked_for_in_its_repository(self):
        """A group that is missing in the list would be looked for among the operators', not be found, and be left out in silence."""
        listed = set(re.findall(r'"([^"]+)"', re.search(r"^KUBERNETES_GROUPS='(.*)'$", LIB.read_text(), re.M).group(1)))
        rendered = {d["apiVersion"].split("/")[0] for env in r.ENVIRONMENTS for tier in r.ENVIRONMENTS[env] for d in r.render_env(env, tier)}
        own = {group for group in rendered if "." not in group or group.endswith(".k8s.io")}
        self.assertGreater(len(own), 4)
        self.assertLessEqual(own, listed)


if __name__ == "__main__":
    unittest.main()
