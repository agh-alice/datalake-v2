"""The job details fetcher as this repository runs it (docs/runbooks/job-details-fetcher.md): at which stage, never on kind, and
never in one of the two charts alone. The program, its image and its chart have tests of their own in
https://github.com/agh-alice/cern-jobs-collector, from which they come as a dependency of the orchestration chart."""

from __future__ import annotations

import re
import tempfile
import unittest

import yaml

import _render as r

CHART = "cern-jobs-collector"
ON = "prod+fetcher"
NAME = "job-details-fetcher"
FILES = tuple(r.ENVIRONMENTS[ON]["orchestration"])


def settings(env):
    """What the dependency is told."""
    return r.values_of("orchestration", r.ENVIRONMENTS[env]["orchestration"])[CHART]


def switches(env, part):
    """Of the program itself, and of its twin that lets it into the database."""
    return settings(env)[part]["enabled"], r.values_of("storage", r.ENVIRONMENTS[env]["storage"])[part]["enabled"]


class Stage(unittest.TestCase):
    def test_production_is_at_stage_7(self):
        # Whoever goes to another stage changes this test in the same commit. 200 a second in peaks and 120 on average over a
        # day rest on the owner's word of 2026-12-25; the 120 protects CERN. More connections than 8 nobody has allowed.
        fetcher = settings("prod")["fetcher"]
        self.assertEqual({k: fetcher[k] for k in ("enabled", "maxRequestsPerSecond", "meanRequestsPerSecond", "maxConnections")},
                         {"enabled": True, "maxRequestsPerSecond": 200, "meanRequestsPerSecond": 120, "maxConnections": 8})
        self.assertIs(settings("prod")["mlclient"]["detailLoops"], False)

    def test_off_nothing_of_it_is_rendered(self):
        for env in r.ENVIRONMENTS:
            for chart in ("storage", "orchestration"):
                self.assertEqual(NAME in yaml.safe_dump_all(r.render_env(env, chart)), settings(env)["fetcher"]["enabled"], f"{env}/{chart}")

    def test_kind_stays_as_it_is_when_production_switches_it_on(self):
        for stage in ("values-fetcher-looks.yaml", "values-fetcher.yaml"):  # standing in for a changed values.yaml
            for chart, first in (("orchestration", stage), ("storage", "values-fetcher.yaml")):
                self.assertEqual(r.render(chart, ("values.yaml", first, "values-kind.yaml")), r.render(chart, ("values.yaml", "values-kind.yaml")), stage)

    def test_the_two_charts_agree(self):
        for env in r.ENVIRONMENTS:
            self.assertEqual(*switches(env, "fetcher"), env)


class NewCollector(unittest.TestCase):
    """In MLClient's place (docs/runbooks/mlclient.md)."""

    def test_production_has_it_on_kind_has_not_and_the_two_charts_agree(self):
        for env in r.ENVIRONMENTS:
            on = env.startswith("prod")
            self.assertEqual(switches(env, "collector"), (on, on), env)

    def test_it_keeps_the_name_of_the_trial_and_stays_off_the_databases_nodes(self):
        (deployment,) = [d for d in r.of_kind(r.render_env("prod", "orchestration"), "Deployment") if d["metadata"]["name"] == "jobs-collector"]
        self.assertEqual(deployment["spec"]["selector"], {"matchLabels": {"app": "jobs-collector"}}, "or Argo CD could not take the trial over")
        affinity = deployment["spec"]["template"]["spec"]["affinity"]
        (term,) = affinity["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        self.assertEqual(term["matchExpressions"], [{"key": "pool", "operator": "NotIn", "values": ["db"]}])
        self.assertIn("preferredDuringSchedulingIgnoredDuringExecution", affinity["podAntiAffinity"])


class Paths(unittest.TestCase):
    """The traces of OpenTelemetry of both programs: the labels and names that all programs of the platform have alike."""

    def test_each_says_the_version_of_its_own_image(self):
        # A digest says no version: the comment beside it does, and whoever changes the one changes the other.
        text = (r.REPO_ROOT / "envs/prod/orchestration/values.yaml").read_text()
        images = {"collector": re.search(r"# (\d+\.\d+\.\d+)-collector: the new collector", text)[1],
                  "fetcher": re.search(r"run from: (\d+\.\d+\.\d+) of cern-jobs-collector", text)[1]}
        for part, version in images.items():
            labels = dict(one.split("=") for one in settings("prod")[part]["otel"]["OTEL_RESOURCE_ATTRIBUTES"].split(","))
            self.assertEqual(labels, {"service.namespace": "alice-datalake", "service.version": version, "deployment.environment.name": "development"}, part)

    def test_whom_they_talk_to_has_the_name_that_all_programs_use(self):
        # CERN's only: the platform's gateway names the database, whose address changes with a recovery (test_backups).
        for part, theirs in (("fetcher", "cern-jalien"), ("collector", "cern-monalisa")):
            names = dict(one.split("=") for one in settings("prod")[part]["otel"]["OTEL_INSTRUMENTATION_COMMON_PEER_SERVICE_MAPPING"].split(","))
            self.assertEqual(list(names.values()), [theirs], part)


class Guards(unittest.TestCase):
    """They are the chart's. Here only that they reach through the dependency, and that the old places are refused."""

    def fails(self, message, *sets, files=FILES):
        with self.assertRaisesRegex(AssertionError, message):
            r.render("orchestration", files, sets)

    def test_never_beside_the_collectors_own_loops(self):
        self.fails("both would ask CERN", f"{CHART}.mlclient.detailLoops=true")

    def test_somebody_has_to_fetch(self):
        self.fails("nobody would fetch", f"{CHART}.fetcher.enabled=false")

    def test_never_more_than_is_allowed_towards_cern(self):
        self.fails("maxRequestsPerSecond", f"{CHART}.fetcher.maxRequestsPerSecond=201")
        self.fails("meanRequestsPerSecond", f"{CHART}.fetcher.meanRequestsPerSecond=121")
        self.fails("maxConnections", f"{CHART}.fetcher.maxConnections=9")

    def test_a_setting_at_its_old_place_is_refused(self):
        # It would do nothing: whoever wants to slow the fetcher down in a hurry has to notice.
        for old in ({"fetcher": {"maxRequestsPerSecond": 15}}, {"mlclient": {"enabled": False}}, {"landingDbCluster": "landing-b"}):
            with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
                yaml.safe_dump(old, f)
                f.flush()
                self.fails(next(iter(old)), files=(*FILES, f.name))


if __name__ == "__main__":
    unittest.main()
