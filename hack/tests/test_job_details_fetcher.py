"""The job details fetcher in the charts (docs/runbooks/job-details-fetcher.md): off, it leaves no trace; on, it is one pod
with the limits CERN has been told about, and never beside the collector's own loops. The program has tests of its own,
collector/tests."""

from __future__ import annotations

import copy
import os
import re
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

import yaml

import _render as r

ON = "prod+fetcher"
LOOKS = "prod+fetcher-looks"
AS_BEFORE = "prod+mlclient"  # the collector with its loops, without the fetcher, whatever production has
NAME = "job-details-fetcher"
FILES = tuple(r.ENVIRONMENTS[ON]["orchestration"])


def named(docs, kind, name=NAME):
    return next((d for d in r.of_kind(docs, kind) if d["metadata"]["name"] == name), None)


def pod(docs, name=NAME):
    return named(docs, "Deployment", name)["spec"]["template"]["spec"]


def env_of(container):
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}


class Off(unittest.TestCase):
    def test_production_is_at_stage_5(self):
        # Whoever goes to another stage changes this test in the same commit.
        values = r.values_of("orchestration", ["values.yaml"])
        self.assertEqual({k: values["fetcher"][k] for k in ("enabled", "maxRequestsPerSecond", "maxConnections")},
                         {"enabled": True, "maxRequestsPerSecond": 120, "maxConnections": 8})
        self.assertIs(values["mlclient"]["detailLoops"], False)

    def test_off_nothing_of_it_is_rendered(self):
        for env, files in r.ENVIRONMENTS.items():
            for chart in ("storage", "orchestration"):
                enabled = r.values_of(chart, files[chart])["fetcher"]["enabled"]
                self.assertEqual(NAME in yaml.safe_dump_all(r.render_env(env, chart)), enabled, f"{env}/{chart}")

    def test_kind_stays_as_it_is_when_production_switches_it_on(self):
        for stage in ("values-fetcher-looks.yaml", "values-fetcher.yaml"):  # standing in for a changed values.yaml
            for chart, first in (("orchestration", stage), ("storage", "values-fetcher.yaml")):
                self.assertEqual(r.render(chart, ("values.yaml", first, "values-kind.yaml")), r.render(chart, ("values.yaml", "values-kind.yaml")), stage)

    def test_the_two_charts_agree(self):
        for env, files in r.ENVIRONMENTS.items():
            self.assertEqual(*(r.values_of(c, files[c])["fetcher"]["enabled"] for c in ("storage", "orchestration")), env)


class Guards(unittest.TestCase):
    def fails(self, message, *sets, files=FILES):
        with self.assertRaisesRegex(AssertionError, message):
            r.render("orchestration", files, sets)

    def test_never_beside_the_collectors_own_loops(self):
        self.fails("both would ask CERN", "mlclient.detailLoops=true")
        r.render("orchestration", FILES, ("mlclient.detailLoops=true", "fetcher.maxRequestsPerSecond=0"))  # it only looks

    def test_somebody_has_to_fetch(self):
        for off in ("fetcher.enabled=false", "fetcher.maxRequestsPerSecond=0", "fetcher.maxConnections=0"):
            self.fails("nobody would fetch", off)
        r.render("orchestration", FILES, ("fetcher.maxRequestsPerSecond=0", "fetcher.nobodyAsks=true"))  # said in so many words

    def test_never_more_than_cern_has_been_told(self):
        self.fails("maxRequestsPerSecond", "fetcher.maxRequestsPerSecond=121")
        self.fails("maxConnections", "fetcher.maxConnections=9")
        r.render("orchestration", FILES, ("fetcher.maxRequestsPerSecond=120", "fetcher.maxConnections=8"))
        source = "".join((r.REPO_ROOT / "collector/src" / f).read_text() for f in ("Brake.java", "Jalien.java"))
        self.assertEqual(re.findall(r"int MOST_\w+ = (\d+);", source), ["120", "8"], "the program has the same ceilings")

    def test_a_setting_that_helm_and_java_read_differently_is_refused(self):
        # "500 " is 0 for Helm, so it passed every check, and 500 for Java. "false" is true for Helm.
        for name, value in (("maxRequestsPerSecond", "500 "), ("maxRequestsPerSecond", "5e2"), ("maxConnections", "20 "), ("maxConnections", 2.5), ("enabled", "false")):
            with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
                yaml.safe_dump({"fetcher": {name: value}}, f)
                f.flush()
                self.fails(name, files=(*FILES, f.name))

    def test_it_needs_the_image_and_the_collector(self):
        self.fails("images.fetcher", "images.fetcher=")
        self.fails("needs mlclient.enabled", "mlclient.enabled=false")


class On(unittest.TestCase):
    docs = property(lambda self: r.render_env(ON, "orchestration"))

    def test_one_pod_at_a_time(self):
        spec = named(self.docs, "Deployment")["spec"]
        self.assertEqual((spec["replicas"], spec["strategy"]), (1, {"type": "Recreate"}))

    def test_the_limits_reach_the_program(self):
        (container,) = pod(self.docs)["containers"]
        env = env_of(container)
        self.assertEqual((env["MAX_REQUESTS_PER_SECOND"], env["MAX_CONNECTIONS"]), ("15", "1"))
        source = (r.REPO_ROOT / "collector/src/Fetcher.java").read_text()
        self.assertEqual(set(re.findall(r'(?:need|number)\("(\w+)"\)', source)) - set(env), set(), "a setting the program needs is missing")

    def test_same_database_and_secrets_as_the_collector(self):
        spec = pod(self.docs)
        ours, theirs = env_of(spec["containers"][0]), env_of(pod(self.docs, "mlclient")["containers"][0])
        for name in ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_DB", "POSTGRES_PASSWORD", "PEM_PASSPHRASE"):
            self.assertEqual(ours[name], theirs[name], name)
        index_step = env_of(spec["initContainers"][0])
        self.assertEqual((index_step["PGHOST"], index_step["PGUSER"], index_step["PGDATABASE"]), (theirs["POSTGRES_HOST"], theirs["POSTGRES_USER"], theirs["POSTGRES_DB"]))

    def test_locked_down(self):
        spec = pod(self.docs)
        self.assertIs(spec["automountServiceAccountToken"], False)
        self.assertIs(spec["securityContext"]["runAsNonRoot"], True)
        for c in spec["containers"] + spec["initContainers"]:
            self.assertIs(c["securityContext"]["readOnlyRootFilesystem"], True)
            self.assertEqual(c["securityContext"]["capabilities"], {"drop": ["ALL"]})
        limit = r.k8s_bytes(spec["containers"][0]["resources"]["limits"]["memory"])
        heap = r.k8s_bytes(re.search(r"-Xmx(\d+)g", spec["containers"][0]["command"][2]).group(1) + "Gi")
        state = r.k8s_bytes(next(v for v in spec["volumes"] if v["name"] == "state")["emptyDir"]["sizeLimit"])
        self.assertGreater(limit, heap + state, "the traces in memory count, too")

    def test_every_start_finds_an_empty_directory_but_for_the_stop(self):
        (line,) = re.findall(r"^\s*(find .*)$", pod(self.docs)["containers"][0]["command"][2], re.M)
        with tempfile.TemporaryDirectory() as state:
            for path in ("traces/350000/3500000001.log", "userkey.pem", "tmp1234", "stop"):
                Path(state, path).parent.mkdir(parents=True, exist_ok=True)
                Path(state, path).touch()
            subprocess.run(["sh", "-c", line], env={**os.environ, "STATE_DIR": state}, check=True)
            self.assertEqual(os.listdir(state), ["stop"])

    def test_index_script_does_not_block_the_collector(self):
        sql = named(self.docs, "ConfigMap")["data"]["indexes.sql"]
        statements = [line for line in sql.splitlines() if line.startswith("CREATE INDEX")]
        self.assertEqual(len(statements), 3)
        for s in statements:
            self.assertIn("CONCURRENTLY IF NOT EXISTS", s)
            self.assertNotIn("last_update", s)

    def test_prometheus_finds_it(self):
        service, monitor = named(self.docs, "Service"), named(self.docs, "ServiceMonitor")
        self.assertEqual(monitor["metadata"]["labels"]["release"], "monitoring")
        self.assertEqual(monitor["spec"]["selector"]["matchLabels"], service["metadata"]["labels"])
        self.assertEqual(service["spec"]["selector"], named(self.docs, "Deployment")["spec"]["template"]["metadata"]["labels"])
        metrics = (r.REPO_ROOT / "collector/src/Metrics.java").read_text()
        for rule in named(self.docs, "PrometheusRule")["spec"]["groups"][0]["rules"]:
            for metric in re.findall(r"job_details_(\w+)", rule["expr"]):
                self.assertRegex(metrics, f'(family|one)\\(s, "{metric}"')


class Collector(unittest.TestCase):
    """The off switch changes the image and the class that is started, and nothing else."""

    def test_the_switch(self):
        on, off = (copy.deepcopy(pod(r.render_env(env, "orchestration"), "mlclient")) for env in (AS_BEFORE, ON))  # the render is cached
        a, b = on["containers"][0], off["containers"][0]
        self.assertTrue(b["image"].startswith("ghcr.io/agh-alice/datalake-v2-collector@sha256:"))
        self.assertIn('-classpath "fetcher:bin:lib/*"', b["command"][2])
        self.assertRegex(b["command"][2], r"(?m)^\s*CollectorWithoutLoops ;$")
        b["command"][2] = b["command"][2].replace("fetcher:bin", "bin").replace("CollectorWithoutLoops", "SimpleClient")
        b["image"] = a["image"]
        self.assertEqual(on, off)

    def test_its_probe_is_not_fooled_by_the_fetchers_writes(self):
        script = {env: named(r.render_env(env, "orchestration"), "ConfigMap", "mlclient-watch")["data"]["watch.sh"] for env in (AS_BEFORE, LOOKS, ON)}
        self.assertIn("last_update > now() - interval '10 s'", script[ON])  # the fetcher never writes it: collector/tests
        self.assertNotIn("n_tup", script[ON])
        self.assertIn("order by job_id desc limit 100000", script[ON])  # not all of a table that grows by a million a day
        self.assertIn('"select n_tup_ins + n_tup_upd from', script[AS_BEFORE])  # its own loops write there, too
        self.assertEqual(script[AS_BEFORE], script[LOOKS])

    def test_its_probe_neither_trusts_nor_blames_a_database_that_does_not_answer(self):
        """The script as rendered, with a psql, a touch and a sleep of our own."""
        script = named(r.render_env(ON, "orchestration"), "ConfigMap", "mlclient-watch")["data"]["watch.sh"]

        def rounds(answers, n):
            """For each time it asked, whether it then renewed the sign of life."""
            with tempfile.TemporaryDirectory() as tmp:
                log = Path(tmp, "log")
                log.touch()
                fakes = {"psql": f'n=$(grep -c ask {log}); echo ask >> {log}; [ "$n" -lt {n} ] || exec sleep 60\n{answers}', "touch": f"echo touch >> {log}", "sleep": ""}
                for name, body in fakes.items():
                    Path(tmp, name).write_text(f"#!/bin/sh\n{body}\n".replace("sleep 60", "/bin/sleep 60"))
                    Path(tmp, name).chmod(0o755)
                process = subprocess.Popen(["sh", "-c", script], env={"PATH": f"{tmp}:{os.environ['PATH']}"}, start_new_session=True)
                deadline = time.monotonic() + 60
                while log.read_text().count("ask") <= n and time.monotonic() < deadline:
                    time.sleep(0.05)
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                return ["touch" in one for one in log.read_text().split("ask\n")[1 : n + 1]]

        self.assertEqual(rounds("echo t", 5), [True] * 5)
        self.assertEqual(rounds("echo f", 5), [False] * 5)
        silent = rounds("exit 2", 160)  # what a timeout and a missing database look like
        gaps = "".join("+" if touched else "-" for touched in silent)
        self.assertRegex(gaps, r"^\+{60}-{14}\+{61}-{14}\+*$", "ten minutes of patience, then long enough for a restart, and again")

    def test_our_image_is_the_collectors_plus_our_classes(self):
        base = re.search(r"^FROM (\S+) AS base$", (r.REPO_ROOT / "collector/Dockerfile").read_text(), re.M).group(1)
        self.assertEqual(base, r.values_of("orchestration", ["values.yaml"])["images"]["mlclient"])


if __name__ == "__main__":
    unittest.main()
