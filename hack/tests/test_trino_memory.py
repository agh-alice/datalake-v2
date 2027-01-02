"""Trino's memory limit per query and node against its heap (envs/prod/compute).

Trino does not start when the limit and the headroom it sets aside (30% of the
heap, unless said otherwise) do not fit into the heap.
"""

from __future__ import annotations

import re
import unittest

import _render as r


def gib(size: str) -> float:
    number, unit = re.fullmatch(r"([\d.]+)(MB|GB)", size).groups()
    return float(number) / (1024 if unit == "MB" else 1)


def coordinator(env: str) -> tuple[dict[str, str], int]:
    """Its config.properties and the heap in GiB, as rendered."""
    (data,) = [
        d["data"] for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if "config.properties" in (d.get("data") or {})
    ]
    properties = dict(line.split("=", 1) for line in data["config.properties"].split() if "=" in line)
    return properties, int(re.search(r"-Xmx(\d+)G", data["jvm.config"]).group(1))


class TrinoMemory(unittest.TestCase):
    def test_the_limit_and_the_headroom_fit_into_the_heap_everywhere(self):
        for env in r.ENVIRONMENTS:
            properties, heap = coordinator(env)
            headroom = properties.get("memory.heap-headroom-per-node")
            headroom = gib(headroom) if headroom else 0.3 * heap
            self.assertLess(gib(properties["query.max-memory-per-node"]) + headroom, heap, env)

    def test_in_production_a_query_may_take_trinos_own_default(self):
        properties, heap = coordinator("prod")
        self.assertEqual((properties["query.max-memory-per-node"], heap), ("2.4GB", 8))

    def test_in_production_there_is_room_beside_the_heap(self):
        """Java keeps the heap it has touched. Buffers and the clients in the container have to live on the rest: 2 GiB were too few."""
        _, heap = coordinator("prod")
        (limit,) = [
            c["resources"]["limits"]["memory"]
            for d in r.of_kind(r.render_env("prod", "compute"), "Deployment")
            for c in d["spec"]["template"]["spec"]["containers"]
            if c["name"] == "trino-coordinator"
        ]
        self.assertGreaterEqual(int(limit.removesuffix("Gi")), heap + 4)


if __name__ == "__main__":
    unittest.main()
