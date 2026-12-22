"""hack/landing-mon-user-secret.py makes a password and a verifier that match."""

import base64
import importlib.util
import json
import subprocess
import sys
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "landing-mon-user-secret.py"
spec = importlib.util.spec_from_file_location("mon_user_secret", SCRIPT)
script = importlib.util.module_from_spec(spec)
spec.loader.exec_module(script)


class MonUserSecret(unittest.TestCase):
    def test_verifier_against_the_example_of_rfc_7677(self):
        self.assertEqual(
            script.scram_verifier("pencil", 4096, base64.b64decode("W22ZaJ0SNY7soEsUEjb6gQ==")),
            "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:"
            "wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=",
        )

    def test_the_secret_holds_a_matching_pair(self):
        run = lambda: json.loads(subprocess.run([sys.executable, SCRIPT], capture_output=True, check=True).stdout)  # noqa: E731
        one, two = run()["stringData"], run()["stringData"]
        self.assertNotEqual(one["password"], two["password"])
        rounds, salt = one["password-scram"].split("$")[1].split(":")
        self.assertEqual(one["password-scram"], script.scram_verifier(one["password"], int(rounds), base64.b64decode(salt)))
        # the collector passes it through a Java .properties file
        self.assertRegex(one["password"], r"^[0-9a-f]{64}$")


if __name__ == "__main__":
    unittest.main()
