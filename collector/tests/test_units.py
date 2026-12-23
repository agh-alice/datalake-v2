from __future__ import annotations

import re

import pytest
import rig

NAMES = re.findall(r"static void (\w+)\(Path dir\)", (rig.HERE / "java/Units.java").read_text())


@pytest.mark.parametrize("name", NAMES)
def test_unit(image, tmp_path, name):
    process = image.java("Units", name, tmp_path, options=["-Dfetcher.faster=60"])
    assert process.wait(60) == 0
