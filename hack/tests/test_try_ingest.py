"""hack/try-ingest.sh, a run of this checkout's source on the real system: its pod is told what the logbook and the
trace of a step need (ingest/src/alice_ingest/runs.py, tracing.py). Run here with a kubectl of our own that keeps
what it is given, and with no cluster in reach."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

import _render as r

KUBECTL = """#!/usr/bin/env bash
case "$*" in
  "config current-context") echo "$STUB_CONTEXT" ;;
  *" create configmap "*) printf 'apiVersion: v1\\nkind: ConfigMap\\nmetadata: {name: source}\\n' ;;
  "label "*) cat ;;
  "create -f -") { echo ---; cat; } >> "$STUB_OUT" ;;
  *" get secret ingest-env") ;;
  *) echo "a call this test does not know: $*" >&2; exit 1 ;;
esac
"""


def pod_of(context: str, command: str = "run-events") -> dict:
    """The pod that `try-ingest.sh --detach <command>` asks for, in this kubectl context."""
    with tempfile.TemporaryDirectory() as folder:
        stub = Path(folder) / "kubectl"
        stub.write_text(KUBECTL)
        stub.chmod(0o755)
        out = Path(folder) / "created.yaml"
        tools = [folder, *(str(Path(shutil.which(tool)).parent) for tool in ("yq", "git")), "/usr/bin", "/bin"]
        env = {
            "PATH": os.pathsep.join(tools), "HOME": folder, "KUBECONFIG": os.devnull,  # nothing to reach by mistake
            "STUB_CONTEXT": context, "STUB_OUT": str(out),
        }  # fmt: skip
        done = subprocess.run(
            ["bash", str(r.REPO_ROOT / "hack" / "try-ingest.sh"), "--detach", command],
            env=env, capture_output=True, text=True, timeout=120,
        )  # fmt: skip
        assert done.returncode == 0, done.stdout + done.stderr
        (pod,) = [d for d in yaml.safe_load_all(out.read_text()) if d and d["kind"] == "Pod"]
        return pod


def given(pod: dict) -> dict:
    return {entry["name"]: entry.get("value") for entry in pod["spec"]["containers"][0]["env"]}


class TryIngest(unittest.TestCase):
    def test_a_trial_has_its_row_and_its_trace(self):
        values = r.values_of("orchestration", ["values.yaml"])
        pod = pod_of("alice")
        env = given(pod)
        self.assertEqual(env["RUN_NAME"], pod["metadata"]["name"])
        self.assertRegex(env["RUN_NAME"], r"^try-ingest-\d{6}$")  # and no CronWorkflow's: a run by hand
        image = values["images"]["ingest"]
        self.assertRegex(env["IMAGE"], rf"^{image} with the source of [0-9a-f]{{7,}}( with changes)?$")
        self.assertEqual(env["TRACES_URL"], values["ingest"]["tracesUrl"])
        self.assertEqual(env["DEPLOYMENT_ENVIRONMENT"], "development")
        self.assertEqual(env["POD_NAMESPACE"], pod["metadata"]["namespace"])

    def test_site_sonar_takes_its_own_image_where_one_is_pinned(self):
        images = r.values_of("orchestration", ["values.yaml"])["images"]
        expected = images["ingestSitesonar"] or images["ingest"]  # none yet: the libraries of the nightly's
        self.assertEqual(pod_of("alice", "run-sitesonar")["spec"]["containers"][0]["image"], expected)

    def test_kind_has_no_collector(self):
        self.assertEqual(given(pod_of("kind-datalake-v2"))["TRACES_URL"], "")


if __name__ == "__main__":
    unittest.main()
