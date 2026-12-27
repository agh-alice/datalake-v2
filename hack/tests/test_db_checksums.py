"""hack/db-checksums.sh with a stand-in for kubectl: in which order it does things, and
above all when it must NOT begin and when it must NOT lift the fence. The whole of it was
run against real instances on 2026-12-25 and 26: docs/runbooks/bootstrap-cyfronet.md, 8.11.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import _render as r

# $STUB holds one file per fact; db-1 is the primary, db-2 and db-3 are copies.
KUBECTL = r"""#!/bin/bash
echo "$*" >> "$STUB/calls"
if [ -e "$STUB/fails" ] && grep -q -F -f "$STUB/fails" <<<"$*"; then echo "Error from server" >&2; exit 1; fi
pod="$(grep -o 'db-[123]' <<<"$*" | head -1)"
fenced() { [ "$(cat "$STUB/fence" 2>/dev/null)" = '["*"]' ]; }
case "$*" in
  *"config view"*) cat "$STUB/server" ;;
  *'fencedInstances=["*"]'*) echo '["*"]' > "$STUB/fence" ;;
  *"fencedInstances- "*|*fencedInstances-) rm -f "$STUB/fence" ;;
  *fencedInstances}*) cat "$STUB/fence" 2>/dev/null ;;
  *PodResizePending*) cat "$STUB/pending" 2>/dev/null ;;
  *podRole=instance*) cat "$STUB/pods" ;;
  *spec.instances*) echo 3 ;;
  *currentPrimary*|*targetPrimary*) cat "$STUB/primary" ;;
  *readyInstances*) fenced || cat "$STUB/ready" ;;
  *"get backup."*) cat "$STUB/backup" 2>/dev/null ;;
  *"get workflows."*) cat "$STUB/work" 2>/dev/null ;;
  *parameters.max_connections*) echo 250 ;;
  *parameters.shared_buffers*) echo 8GB ;;
  *pgrep*)   # what the pod says about itself
    postgres=no; { [ -e "$STUB/runs-$pod" ] || ! fenced; } && postgres=yes
    left=no; [ -e "$STUB/left-$pod" ] && left=yes
    echo "$postgres $left $(cat "$STUB/version-$pod") $(cat "$STUB/state-$pod" 2>/dev/null || echo shut down)" ;;
  *"pg_checksums --"*)
    if [ -e "$STUB/breaks-$pod" ]; then echo "pg_checksums: error: made up"; exit 1; fi
    [ -e "$STUB/lies-$pod" ] || { [[ "$*" == *--enable* ]] && echo 1 || echo 0; } > "$STUB/version-$pod"
    [ ! -e "$STUB/fence-goes" ] || rm -f "$STUB/fence"
    echo "Blocks written: 1"; echo "Checksums done" ;;
  *"show data_checksums"*) [ "$(cat "$STUB/version-$pod")" = 1 ] && echo on || echo off ;;
  *"show shared_buffers"*) echo 8GB ;;
  *"show max_connections"*) echo 250 ;;
  *"select 1"*) echo 1 ;;
  *"count(*)"*) echo 2 ;;
  *to_char*) echo 06:00:00 ;;
esac
exit 0
"""


class Checksums(unittest.TestCase):
    def setUp(self):
        self.stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.stub)
        for name, text in (("kubectl", KUBECTL), ("sleep", "#!/bin/bash\n")):
            (self.stub / name).write_text(text)
            (self.stub / name).chmod(0o755)
        self.facts(pods="db-1 db-2 db-3", primary="db-1", ready="3", server="https://example:6443", **{f"version-db-{i}": "0" for i in (1, 2, 3)})

    def facts(self, **files):
        for name, text in files.items():
            (self.stub / name.replace("_", "-")).write_text(text + "\n")

    def run_it(self, command="enable", primary="db-1", **more):
        env = {**os.environ, **more, "STUB": str(self.stub), "PATH": f"{self.stub}:{os.environ['PATH']}", "STOP_SECONDS": "1", "START_SECONDS": "1"}
        done = subprocess.run([str(r.REPO_ROOT / "hack/db-checksums.sh"), command, "landing", primary], env=env, capture_output=True, text=True, timeout=60)
        calls = self.stub / "calls"
        self.calls = calls.read_text().splitlines() if calls.exists() else []
        return done

    def at(self, text):
        return [i for i, call in enumerate(self.calls) if text in call]

    def test_order(self):
        done = self.run_it()
        self.assertEqual(done.returncode, 0, done.stderr)
        fence, sums, lift = self.at('fencedInstances=["*"]'), self.at("pg_checksums --enable"), self.at("fencedInstances-")
        self.assertEqual((len(fence), len(sums), len(lift)), (1, 3, 1))
        self.assertLess(self.at("checkpoint")[0], fence[0])
        self.assertLess(fence[0], sums[0])
        self.assertLess(sums[-1], lift[0])
        self.assertIn("streaming copies: 2 of 2", done.stdout)
        self.assertIn("Cluster landing in datalake-storage, primary db-1, on https://example:6443", done.stdout.splitlines()[0])

    def test_look_changes_nothing(self):
        self.assertEqual(self.run_it("look").returncode, 0)
        for change in ("annotate", "pg_checksums --", "checkpoint"):
            self.assertEqual(self.at(change), [], change)

    def test_does_not_begin(self):
        for fact, text in (("primary", "db-2"), ("pods", "db-1 db-2"), ("ready", "2"), ("backup", "x running"), ("work", "workflow/ingest-nightly"),
                           ("pending", "no room"), ("server", ""), ("fence", '["db-2"]'), ("fails", "get workflows."), ("fails", "podRole=instance")):
            with self.subTest(fact=fact, text=text):
                self.setUp()
                self.facts(**{fact: text})
                self.assertNotEqual(self.run_it().returncode, 0)
                self.assertEqual(self.at("annotate"), [])

    def test_asks_no_other_server(self):
        self.assertEqual(self.run_it(EXPECT_SERVER="https://example:6443").returncode, 0)
        self.setUp()
        done = self.run_it(EXPECT_SERVER="https://somewhere-else:6443")
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("not https://somewhere-else:6443", done.stderr)
        self.assertEqual([c for c in self.calls if not c.startswith("config view")], [])

    def test_does_not_lift(self):
        for fact in ("runs-db-2", "left-db-3", "breaks-db-1", "lies-db-2", "state-db-3"):
            with self.subTest(fact=fact):
                self.setUp()
                self.facts(**{fact: "x"})
                done = self.run_it()
                self.assertNotEqual(done.returncode, 0)
                self.assertEqual(self.at("fencedInstances-"), [])
                self.assertIn("DOWN and fenced", done.stderr)

    def test_a_fence_that_disappears_is_noticed(self):
        self.facts(fence_goes="x")
        done = self.run_it()
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("THE FENCE IS GONE", done.stderr)
        self.assertNotIn("DOWN and fenced", done.stderr)

    def test_a_second_start_goes_on(self):
        self.facts(fence='["*"]', **{"version-db-1": "1"})
        done = self.run_it()
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("db-1 has it already", done.stdout)
        self.assertEqual(len(self.at("pg_checksums --enable")), 2)

    def test_nothing_to_do(self):
        self.facts(**{f"version-db-{i}": "1" for i in (1, 2, 3)})
        done = self.run_it()
        self.assertEqual((done.returncode, self.at("annotate")), (0, []), done.stderr)


if __name__ == "__main__":
    unittest.main()
