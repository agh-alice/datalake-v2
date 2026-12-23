"""A missing entry in the secret store must not take a working copy away.

Why: envs/prod/storage/templates/external-secrets.yaml.
"""

from __future__ import annotations

import unittest

import _render as r


class SecretsStay(unittest.TestCase):
    def test_every_external_secret_retains_its_copy(self):
        seen = 0
        for env, files in r.ENVIRONMENTS.items():
            for chart in files:
                for doc in r.render_env(env, chart):
                    if doc and doc["kind"] == "ExternalSecret":
                        seen += 1
                        self.assertEqual(doc["spec"]["target"].get("deletionPolicy"), "Retain", f"{env}/{chart}/{doc['metadata']['name']}")
        self.assertGreaterEqual(seen, 9)


if __name__ == "__main__":
    unittest.main()
