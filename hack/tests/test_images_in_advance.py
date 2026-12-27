"""The DaemonSets that hold large images on the nodes (templates/images-in-advance.yaml of two charts): the image and the
nodes have to be the ones of the pods they are for, or they hold nothing of use; and nobody may wait for them."""

from __future__ import annotations

import unittest

import _render as r

WAVE = "argocd.argoproj.io/sync-wave"


def holder(env, tier):
    return [d for d in r.of_kind(r.render_env(env, tier), "DaemonSet") if d["metadata"]["name"] == "images-in-advance"]


def pod(daemonset):
    return daemonset["spec"]["template"]["spec"]


def held(daemonset):
    """The images whose volume is mounted: the kubelet's clean-up spares only those."""
    spec = pod(daemonset)
    mounted = {m["name"] for c in spec["containers"] for m in c["volumeMounts"]}
    return {v["image"]["reference"] for v in spec["volumes"] if v["name"] in mounted}


class ImagesInAdvance(unittest.TestCase):
    def test_lakekeeper(self):
        (daemonset,) = holder("prod", "storage")
        (catalog,) = [d["spec"]["template"]["spec"] for d in r.of_kind(r.render_env("prod", "storage"), "Deployment")
                      if d["metadata"]["name"] == "lakekeeper"]
        self.assertEqual(held(daemonset), {c["image"] for c in catalog["containers"]})
        for key in ("nodeSelector", "tolerations"):
            self.assertEqual(pod(daemonset)[key], catalog[key])

    def test_ingest(self):
        (daemonset,) = holder("prod", "orchestration")
        runs = [w["spec"]["workflowSpec"] for w in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow")
                if w["metadata"]["name"].startswith("ingest-")]
        self.assertTrue(runs)
        self.assertTrue(held(daemonset) & {t["container"]["image"] for run in runs for t in run["templates"] if "container" in t})
        # held wherever a step may land: the faster node, too, or the first night there waits for a download
        for run in runs:
            for template in run["templates"]:
                if "container" in template:
                    self.assertLessEqual(r.pools(template, run), r.pools(pod(daemonset)), template["name"])
        self.assertEqual(r.pools(pod(daemonset)), {"workers", "avx2"})

    def test_new_collector(self):
        (daemonset,) = holder("prod", "orchestration")
        (collector,) = [d["spec"]["template"]["spec"] for d in r.of_kind(r.render_env("prod", "orchestration"), "Deployment")
                        if d["metadata"]["name"] == "jobs-collector"]
        self.assertLessEqual({c["image"] for c in collector["containers"]}, held(daemonset))
        # it may land on every node of the DaemonSet, and on some more: there it has to wait
        (term,) = collector["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        self.assertEqual(term["matchExpressions"], [{"key": "pool", "operator": "NotIn", "values": ["db"]}])
        self.assertEqual(r.pools(pod(daemonset)), {"workers", "avx2"})

    def test_nothing_is_held_that_no_pod_uses(self):
        used = {"storage": set(), "orchestration": set()}
        for tier, images in used.items():
            for d in r.render_env("prod", tier):
                if d["metadata"]["name"] == "images-in-advance":
                    continue
                spec = d.get("spec") or {}
                if d["kind"] == "Deployment":
                    images |= {c["image"] for c in spec["template"]["spec"]["containers"]}
                elif d["kind"] == "CronWorkflow":
                    images |= {t["container"]["image"] for t in spec["workflowSpec"]["templates"] if "container" in t}
            (daemonset,) = holder("prod", tier)
            self.assertLessEqual(held(daemonset), images, tier)

    def test_nobody_waits_for_them(self):
        # Argo CD waits for the health of every wave but the last, and of all of them where a PostSync hook follows
        for tier in ("storage", "orchestration"):
            (daemonset,) = holder("prod", tier)
            last = int(daemonset["metadata"]["annotations"][WAVE])
            for other in r.render_env("prod", tier):
                notes = other["metadata"].get("annotations") or {}
                if other["metadata"]["name"] == "images-in-advance" or notes.get("helm.sh/hook") == "test":
                    continue
                self.assertLess(int(notes.get(WAVE, "0")), last, other["metadata"]["name"])
                # Argo CD takes Helm's post-install and post-upgrade for PostSync, unless its own annotation says otherwise
                hook = notes.get("argocd.argoproj.io/hook") or notes.get("helm.sh/hook", "").replace("post-", "PostSync-")
                self.assertNotIn("PostSync", hook, other["metadata"]["name"])

    def test_first_to_go_on_a_full_disk(self):
        # The kubelet ranks by "uses more than it asked for" before priority (pkg/kubelet/eviction/helpers.go): a pod that
        # writes nothing goes after every pod with a log, whatever its priority
        for tier in ("storage", "orchestration"):
            (daemonset,) = holder("prod", tier)
            (container,) = pod(daemonset)["containers"]
            self.assertIn("echo ", " ".join(container["command"]))
            self.assertNotIn("ephemeral-storage", container["resources"]["requests"])
            self.assertEqual(pod(daemonset)["priorityClassName"], "images-in-advance")

    def test_not_on_kind(self):
        for env in ("kind", "kind-no-s3"):
            for tier in ("storage", "orchestration"):
                self.assertEqual(holder(env, tier), [])


if __name__ == "__main__":
    unittest.main()
