"""The ingest CronWorkflows and the `ingest-env` ExternalSecret are gated by
ONE value, `ingest.enabled` (envs/prod/orchestration/values.yaml). On in
production since 2026-12-22 (docs/runbooks/bootstrap-cyfronet.md, 8.7); on in
kind, where MinIO stands in for S3, and off in kind without it, whatever
production says. `lake` catalog: only ever present in the
kind (MinIO) state and the prod+lake (G2) state.
"""

from __future__ import annotations

import re
import unittest

import _render as r

CRON_NAMES = {"ingest-nightly", "ingest-sitesonar", "ingest-maintenance"}
SETTINGS = {"S3_ENDPOINT", "S3_BUCKET", "S3_REGION", "LAKEKEEPER_URI", "LAKEKEEPER_WAREHOUSE", "TRINO_URI"}
SECRETS = {"PG_URL", "S3_ACCESS_KEY", "S3_SECRET_KEY"}


def names(docs, kind):
    return {d["metadata"]["name"] for d in r.of_kind(docs, kind)}


def steps(env):
    """[(step, its container, its `env` as a dict)] of the three CronWorkflows."""
    return [
        (template["name"], container, {e["name"]: e["value"] for e in container.get("env", [])})
        for workflow in r.of_kind(r.render_env(env, "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow")
        if workflow["metadata"]["name"] in CRON_NAMES
        for template in workflow["spec"]["workflowSpec"]["templates"]
        if (container := template.get("container"))
    ]


class IngestGate(unittest.TestCase):
    def test_prod_has_all_three_cronworkflows_and_the_secret(self):
        docs = r.render_env("prod", "orchestration", (r.SITESONAR_PINNED,))
        self.assertEqual(names(docs, "CronWorkflow"), CRON_NAMES, "these three and nothing else")
        self.assertIn("ingest-env", names(docs, "ExternalSecret"))

    def test_switched_off_leaves_nothing_behind(self):
        # An `ingest-env` ExternalSecret alone would sit red without its remote
        # Secret. The workflow alerts and the pipeline-runner RBAC stay.
        docs = r.render("orchestration", ("values.yaml",), ("ingest.enabled=false",))
        self.assertEqual(names(docs, "CronWorkflow"), set())
        self.assertNotIn("ingest-env", names(docs, "ExternalSecret"))

    def test_site_sonar_is_there_only_with_an_image_of_its_own(self):
        """The import of the images from before the allow-list keeps every field of a file: no CronWorkflow, to start by
        schedule or by hand, until an image of the new one is pinned."""
        values = r.values_of("orchestration", ["values.yaml"])
        unpinned = ("images.ingestSitesonar=", "ingest.sitesonarSuspended=true")  # whatever production has
        docs = r.render_env("prod", "orchestration", unpinned)
        self.assertEqual(names(docs, "CronWorkflow"), CRON_NAMES - {"ingest-sitesonar"})
        workflows = {
            d["metadata"]["name"]: d["spec"]
            for d in r.of_kind(r.render_env("prod", "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow")
        }
        image = r.SITESONAR_PINNED.partition("=")[2]
        (step,) = workflows["ingest-sitesonar"]["workflowSpec"]["templates"]
        self.assertEqual(step["container"]["image"], image)
        self.assertIn({"name": "IMAGE", "value": image}, step["container"]["env"])
        for name in ("ingest-nightly", "ingest-maintenance"):
            for template in workflows[name]["workflowSpec"]["templates"]:
                if "container" in template:
                    self.assertEqual(template["container"]["image"], values["images"]["ingest"], template["name"])

    def test_the_old_import_cannot_be_started(self):
        with self.assertRaisesRegex(AssertionError, "first pin an image built from a main that has the allow-list"):
            r.render("orchestration", ("values.yaml",), ("ingest.sitesonarSuspended=false", "images.ingestSitesonar="))
        # the nightly's image of 1 January 2027, the last from before the list
        old = "ghcr.io/agh-alice/datalake-v2-ingest@sha256:eb5f03d8dc13f366f716c82eba6d6a36e3bceabf3e8567688ff6c78b743c0567"
        with self.assertRaisesRegex(AssertionError, "an image from before the allow-list"):
            r.render("orchestration", ("values.yaml",), (f"images.ingestSitesonar={old}",))

    def test_only_a_digest_of_our_image_is_pinned_for_site_sonar(self):
        for image in (
            "ghcr.io/agh-alice/datalake-v2-ingest:latest",
            "ghcr.io/agh-alice/datalake-v2-ingest@sha256:" + "1" * 63,
            "ghcr.io/somebody/else@sha256:" + "1" * 64,
            "ghcr.io/agh-alice/datalake-v2-ingest:tag@sha256:" + "1" * 64,
        ):
            said = "images.ingestSitesonar is no digest of our image"
            with self.subTest(image), self.assertRaisesRegex(AssertionError, said):
                r.render("orchestration", ("values.yaml",), (f"images.ingestSitesonar={image}",))

    def test_a_site_sonar_file_can_be_left_out(self):
        def given(*sets):
            docs = r.render_env("prod", "orchestration", (r.SITESONAR_PINNED, *sets))
            (step,) = next(
                d for d in r.of_kind(docs, "CronWorkflow") if d["metadata"]["name"] == "ingest-sitesonar"
            )["spec"]["workflowSpec"]["templates"]
            return {e["name"]: e["value"] for e in step["container"]["env"]}

        self.assertNotIn("SITESONAR_SKIP", given())  # none is left out
        # (a comma in a value of `--set` takes a backslash)
        both = "1798495141,1798581541"
        self.assertEqual(given("ingest.sitesonarSkip=" + both.replace(",", "\\,"))["SITESONAR_SKIP"], both)
        with self.assertRaisesRegex(AssertionError, "ingest.sitesonarSkip is a text, in quotes"):
            given("ingest.sitesonarSkip=1798495141")  # a number, which Helm would write as 1.798495141e+09

    def test_site_sonar_is_over_before_the_nightly_starts(self):
        docs = r.render_env("prod", "orchestration", (r.SITESONAR_PINNED,))
        workflows = {d["metadata"]["name"]: d["spec"] for d in r.of_kind(docs, "CronWorkflow")}
        (minute, hour), (n_minute, n_hour) = (
            workflows[name]["schedules"][0].split()[:2] for name in ("ingest-sitesonar", "ingest-nightly")
        )
        self.assertGreaterEqual(int(hour) * 60 + int(minute), 22 * 60)  # CERN makes the day's file at 21:59 UTC
        latest_end = int(hour) * 3600 + int(minute) * 60 + workflows["ingest-sitesonar"]["workflowSpec"]["activeDeadlineSeconds"]
        self.assertLessEqual(latest_end, 24 * 3600 + int(n_hour) * 3600 + int(n_minute) * 60)

    def test_kind_has_all_three_cronworkflows_and_the_secret(self):
        docs = r.render_env("kind", "orchestration", (r.SITESONAR_PINNED,))
        self.assertEqual(names(docs, "CronWorkflow") & CRON_NAMES, CRON_NAMES)
        self.assertIn("ingest-env", names(docs, "ExternalSecret"))

    def test_kind_without_s3_does_not_follow_production(self):
        docs = r.render_env("kind-no-s3", "orchestration")
        self.assertEqual(names(docs, "CronWorkflow") & CRON_NAMES, set())
        self.assertNotIn("ingest-env", names(docs, "ExternalSecret"))
        # ...but the kind canary and alert receiver stay, so the Argo
        # Workflows / Alertmanager pipeline is still verified without S3.
        self.assertIn("hello", names(docs, "CronWorkflow"))

    def test_maintenance_never_meets_a_scheduled_nightly(self):
        """While a nightly runs, maintenance does nothing, exits 0 and waits another
        week; no alert says so (maintenance.py). So it starts after the latest moment
        a nightly can end."""
        workflows = {d["metadata"]["name"]: d["spec"] for d in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow")}
        start = {}
        for name in ("ingest-nightly", "ingest-maintenance"):
            (schedule,) = workflows[name]["schedules"]
            minute, hour = schedule.split()[:2]
            start[name] = int(hour) * 3600 + int(minute) * 60
        latest_end = start["ingest-nightly"] + workflows["ingest-nightly"]["workflowSpec"]["activeDeadlineSeconds"]
        self.assertLessEqual(latest_end, start["ingest-maintenance"])
        # `trace_text` comes before `trace_usage`, so an hour was not sure to reach the second. It is
        # over before the next night begins.
        deadline = workflows["ingest-maintenance"]["workflowSpec"]["activeDeadlineSeconds"]
        self.assertEqual(deadline, 14400)
        self.assertLessEqual(start["ingest-maintenance"] + deadline, 24 * 3600 + start["ingest-nightly"])

    def test_no_step_can_fill_its_node(self):
        """A run writes what it loads to the node's disk first, and the collector
        may live on the same node."""
        for env in ("prod", "kind"):
            for workflow in r.of_kind(r.render_env(env, "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow"):
                if workflow["metadata"]["name"] not in CRON_NAMES:
                    continue
                for template in workflow["spec"]["workflowSpec"]["templates"]:
                    if step := template.get("container"):
                        self.assertIn("ephemeral-storage", step["resources"]["limits"], (env, template["name"]))
                        if step["args"] == ["run-sitesonar"]:
                            limit = {e["name"]: e["value"] for e in step["env"]}["SITESONAR_LIMIT"]
                            self.assertLessEqual(int(limit), 30, env)
                            # production loads every night; kind does not fetch from CERN by a schedule
                            self.assertIs(workflow["spec"]["suspend"], env == "kind", env)

    def test_where_the_steps_run(self):
        """The load and retention, one busy processor each, prefer the faster node outside
        the workers (avx2-0); without it they run on a worker. Everything else stays on the
        workers. Nothing lands on the databases' nodes or the control plane, which has no
        taint."""
        faster = [{"key": "cpu", "operator": "In", "values": ["x86-64-v3"]}]
        seen = set()
        for workflow in r.of_kind(r.render_env("prod", "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow"):
            name, spec = workflow["metadata"]["name"], workflow["spec"]["workflowSpec"]
            if name not in CRON_NAMES:
                continue
            for template in spec["templates"]:
                if "container" not in template:
                    continue
                if name == "ingest-nightly" and template["name"] in (
                    "run-nightly", "run-events", "run-texts", "run-retention",
                ):
                    seen.add(template["name"])
                    self.assertEqual(r.pools(template, spec), {"workers", "avx2"}, template["name"])
                    preferred = template["affinity"]["nodeAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
                    self.assertEqual([p["preference"]["matchExpressions"] for p in preferred], [faster])
                else:
                    self.assertEqual(r.pools(template, spec), {"workers"}, (name, template["name"]))
        self.assertEqual(seen, {"run-nightly", "run-events", "run-texts", "run-retention"})
        # hack/try-ingest.sh reads it for its own pods.
        self.assertEqual(r.values_of("orchestration", ["values.yaml"])["ingest"]["nodeSelector"], {"pool": "workers"})

    def test_kind_has_no_pools_and_asks_for_none(self):
        for workflow in r.of_kind(r.render_env("kind", "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow"):
            spec = workflow["spec"]["workflowSpec"]
            for part in [spec, *spec["templates"]]:
                self.assertNotIn("nodeSelector", part, workflow["metadata"]["name"])
                self.assertNotIn("affinity", part, workflow["metadata"]["name"])

    def test_the_loads_limits_fit_the_faster_node(self):
        """avx2-0 had 24.8 GiB of disk free (2026-12-27); a load of everything wrote 3.0 GB at
        the most, and took 3.7 GiB of memory at the peak (values.yaml)."""
        nightly = next(d for d in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow")
                       if d["metadata"]["name"] == "ingest-nightly")
        step = next(t["container"] for t in nightly["spec"]["workflowSpec"]["templates"] if t["name"] == "run-nightly")
        self.assertEqual(step["resources"]["limits"], {"memory": "12Gi", "ephemeral-storage": "12Gi"})

    def test_what_runs_on_the_faster_node_fits_it(self):
        """run-events, run-texts and run-retention, one after the other (below), and Trino is on avx2-0:
        31 GiB of memory, and 24.8 GiB of disk free (2026-12-27)."""
        nightly = next(d for d in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow")
                       if d["metadata"]["name"] == "ingest-nightly")
        limits = {t["name"]: t["container"]["resources"]["limits"]
                  for t in nightly["spec"]["workflowSpec"]["templates"] if "container" in t}
        trino = r.values_of("compute", ["values.yaml"])["trino"]["coordinator"]["resources"]["limits"]["memory"]
        gib = lambda quantity: int(quantity.removesuffix("Gi"))
        for name in ("run-events", "run-texts", "run-retention"):
            self.assertLessEqual(gib(limits[name]["memory"]) + gib(trino), 31 - 4, name)  # 4 for the node itself
            self.assertLessEqual(gib(limits[name]["ephemeral-storage"]), 24, name)
        self.assertEqual(limits["run-events"], {"memory": "6Gi", "ephemeral-storage": "5Gi"})
        self.assertEqual(limits["run-texts"], {"memory": "6Gi", "ephemeral-storage": "5Gi"})

    def test_the_history_and_the_texts_have_steps_of_their_own(self):
        """A kill for memory or a hang there stops neither retention nor the views. One after the other,
        however each ends: the history, the texts, then retention, which would else hold a job for a text
        that is only an hour late. The check waits for both loads, so that nothing still being loaded is
        called missing."""
        nightly = next(d for d in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow")
                       if d["metadata"]["name"] == "ingest-nightly")
        spec = nightly["spec"]["workflowSpec"]
        templates = {t["name"]: t for t in spec["templates"]}
        tasks = {t["name"]: t for t in templates["main"]["dag"]["tasks"]}
        self.assertFalse([t for t in tasks.values() if "dependencies" in t])  # Argo does not take both in one DAG
        for name in ("run-events", "apply-views"):
            self.assertEqual(tasks[name]["depends"], "run-nightly", name)
        events = "(run-events || run-events.Failed || run-events.Errored)"
        texts = "(run-texts || run-texts.Failed || run-texts.Errored)"
        self.assertEqual(tasks["run-texts"]["depends"], f"run-nightly && {events}")
        self.assertEqual(tasks["run-retention"]["depends"], f"run-nightly && {texts}")
        self.assertEqual(tasks["check-freshness"]["depends"], f"run-nightly && {events} && {texts}")
        load = templates["run-nightly"]
        for name in ("run-events", "run-texts"):
            step = templates[name]
            for part in ("retryStrategy", "affinity"):
                self.assertEqual(step[part], load[part], (name, part))
            self.assertEqual(step["container"]["resources"]["requests"], load["container"]["resources"]["requests"])
            self.assertEqual(step["container"]["args"], [name])
        # The texts wait for the history, and the check for both: every try of the two, with the 5 and 10 minutes
        # between them, inside what the whole night has.
        tries = sum(3 * templates[name]["activeDeadlineSeconds"] + 300 + 600 for name in ("run-events", "run-texts"))
        self.assertLess(tries, spec["activeDeadlineSeconds"])

    def test_the_check_is_told_when_the_night_began(self):
        """What has to be in the lake is what was quiet before this night, and a lake that
        has gone back cannot be asked when that was (ingest/.../completeness.py). Argo puts
        the workflow's creation time in, RFC 3339, the same for every try."""
        docs = r.render_env("prod", "orchestration")
        nightly = next(d for d in r.of_kind(docs, "CronWorkflow") if d["metadata"]["name"] == "ingest-nightly")
        step = next(t["container"] for t in nightly["spec"]["workflowSpec"]["templates"] if t["name"] == "check-freshness")
        self.assertIn({"name": "NIGHT_BEGAN", "value": "{{workflow.creationTimestamp}}"}, step["env"])

    def test_the_retention_in_git_is_the_one_that_counts(self):
        """Until 2026-12-22 it came from a hand-made Secret, and the value in Git did nothing."""
        for step in ("run-nightly", "run-texts", "run-retention"):
            docs = r.render("orchestration", ("values.yaml",), ("ingest.retentionDays=7",))
            nightly = next(d for d in r.of_kind(docs, "CronWorkflow") if d["metadata"]["name"] == "ingest-nightly")
            container = next(t["container"] for t in nightly["spec"]["workflowSpec"]["templates"] if t["name"] == step)
            self.assertIn({"name": "RETENTION_DAYS", "value": "7"}, container["env"])

    def test_external_secrets_state_the_servers_defaults(self):
        """Otherwise Argo CD sees a difference for ever, and tries to correct it."""
        for tier in ("storage", "compute", "orchestration"):
            for secret in r.of_kind(r.render_env("prod", tier), "ExternalSecret"):
                name = secret["metadata"]["name"]
                self.assertEqual(secret["spec"]["target"].get("creationPolicy"), "Owner", name)
                for entry in secret["spec"]["data"]:
                    given = {k: entry["remoteRef"].get(k) for k in ("conversionStrategy", "decodingStrategy", "metadataPolicy")}
                    self.assertEqual(given, {"conversionStrategy": "Default", "decodingStrategy": "None", "metadataPolicy": "None"}, name)

    def test_the_gate_is_one_value(self):
        vals = r.values_of("orchestration", ["values.yaml"])
        self.assertIs(vals["ingest"]["enabled"], True)
        kind = r.values_of("orchestration", r.ENVIRONMENTS["kind"]["orchestration"])
        self.assertIs(kind["ingest"]["enabled"], True)
        no_s3 = r.values_of("orchestration", r.ENVIRONMENTS["kind-no-s3"]["orchestration"])
        self.assertIs(no_s3["ingest"]["enabled"], False)


class Settings(unittest.TestCase):
    """The plain settings are `env` from `ingest.settings`; the Secret holds only
    what is secret."""

    def test_every_step_has_all_of_them(self):
        for env in ("prod", "kind"):
            self.assertEqual(len(steps(env)), 9, env)
            for name, container, given in steps(env):
                self.assertEqual({k for k in SETTINGS if given.get(k)}, SETTINGS, (env, name))
                self.assertEqual(container["envFrom"], [{"secretRef": {"name": "ingest-env"}}], (env, name))

    def test_the_external_secret_asks_for_the_three_secrets_only(self):
        for env in ("prod", "kind"):
            docs = r.of_kind(r.render_env(env, "orchestration"), "ExternalSecret")
            (secret,) = [d for d in docs if d["metadata"]["name"] == "ingest-env"]
            self.assertEqual({d["secretKey"] for d in secret["spec"]["data"]}, SECRETS, env)

    def test_production_writes_where_its_lake_is(self):
        lake = r.values_of("compute", ["values.yaml"])["global"]["lake"]
        for name, _, given in steps("prod"):
            self.assertEqual(given["S3_BUCKET"], f"{lake['bucket']}/{lake['keyPrefix']}", name)
            self.assertEqual(given["S3_ENDPOINT"], lake["endpoint"], name)
            self.assertEqual(given["S3_REGION"], lake["region"], name)
            self.assertEqual(given["LAKEKEEPER_WAREHOUSE"], lake["warehouse"], name)

    def test_kind_writes_into_the_minio_warehouse(self):
        # hack/lakekeeper-warehouse.sh makes the warehouse from these two.
        config = (r.REPO_ROOT / "hack" / "lib" / "warehouse-config.sh").read_text()
        bucket, prefix = (re.search(rf'^{k}="(.+)"$', config, re.M)[1] for k in ("WAREHOUSE_BUCKET", "WAREHOUSE_KEY_PREFIX"))
        (catalog,) = [d for d in r.of_kind(r.render_env("kind", "compute"), "ConfigMap") if d["metadata"]["name"] == "trino-catalog"]
        lake = dict(line.split("=", 1) for line in catalog["data"]["lake.properties"].splitlines() if line.strip())
        for name, _, given in steps("kind"):
            self.assertEqual(given["S3_BUCKET"], f"{bucket}/{prefix}", name)
            self.assertEqual(given["S3_ENDPOINT"], lake["s3.endpoint"], name)
            self.assertEqual(given["S3_REGION"], lake["s3.region"], name)


class LakeCatalog(unittest.TestCase):
    @staticmethod
    def catalogs(env):
        cms = [d for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if d["metadata"]["name"].endswith("catalog")]
        out = {k.removesuffix(".properties"): v for cm in cms for k, v in cm["data"].items()}
        return out

    def test_lake_present_only_where_s3_exists(self):
        self.assertIn("lake", self.catalogs("prod+lake"))
        self.assertIn("lake", self.catalogs("kind"))
        self.assertNotIn("lake", self.catalogs("kind-no-s3"))

    def test_landing_catalog_present_everywhere(self):
        for env in r.ENVIRONMENTS:
            self.assertIn("landing", self.catalogs(env), env)


if __name__ == "__main__":
    unittest.main()
