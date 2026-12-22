"""Every values-*.yaml overlay in a tier chart must be exercised by the
render tests (ENVIRONMENTS in _render.py) -- otherwise a new overlay is a
deployed state no test ever renders."""

from __future__ import annotations

import unittest

import _render as r


class EnvironmentsMatrix(unittest.TestCase):
    def test_every_values_file_is_in_the_matrix(self):
        for chart in r.CHARTS:
            on_disk = {p.name for p in r.chart_dir(chart).glob("values*.yaml")}
            in_matrix = {f for env in r.ENVIRONMENTS.values() for f in env[chart]}
            self.assertEqual(on_disk, in_matrix, f"{chart}: values files on disk vs hack/tests/_render.py ENVIRONMENTS")


if __name__ == "__main__":
    unittest.main()
