"""Where `extract_training_data.py` takes its key and token from, and that neither shows anywhere. The S3 key
can delete every bucket we have, and a command line is read by everybody on a shared machine.

Run with: python -m unittest discover -s tools/tests
"""

from __future__ import annotations

import contextlib
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import extract_training_data as etd  # noqa: E402

KEY_ID, SECRET, TOKEN = "Planted-id-4Kd", "Planted-secret-7x9Q", "Planted-token-2Pm"
PLANTED = (KEY_ID, SECRET, TOKEN)
BASE = ["--output-dir", "o", "--catalog-uri", "u"]
ENDPOINT = ["--s3-endpoint", "http://s3.example:9000"]
ENV = {"AWS_ACCESS_KEY_ID": KEY_ID, "AWS_SECRET_ACCESS_KEY": SECRET, "ALICE_CATALOG_TOKEN": TOKEN}


def parse(*argv, environ=ENV):
    """(the arguments or None, everything that was printed)"""
    said = io.StringIO()
    with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
        try:
            return etd.parse_args([*BASE, *argv], environ=environ), said.getvalue()
        except SystemExit:
            return None, said.getvalue()


class KeyFile(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)

    def file(self, text=f"[default]\naws_access_key_id = {KEY_ID}\naws_secret_access_key = {SECRET}\n", mode=0o600):
        path = self.directory / "key"
        path.write_text(text)
        path.chmod(mode)
        return str(path)


class TestWhereTheyComeFrom(KeyFile):
    def test_from_the_environment_without_a_word(self):
        args, said = parse(*ENDPOINT)
        self.assertEqual((args.s3_access_key, args.s3_secret_key, args.token), PLANTED)
        self.assertEqual(said, "")

    def test_from_an_aws_credentials_file_which_goes_before_the_environment(self):
        other = {"AWS_ACCESS_KEY_ID": "another", "AWS_SECRET_ACCESS_KEY": "another", "ALICE_CATALOG_TOKEN": TOKEN}
        args, said = parse(*ENDPOINT, "--s3-key-file", self.file(), environ=other)
        self.assertEqual((args.s3_access_key, args.s3_secret_key), (KEY_ID, SECRET))
        self.assertEqual(said, "")

    def test_a_percent_sign_in_a_key_is_a_percent_sign(self):
        path = self.file("[default]\naws_access_key_id = a\naws_secret_access_key = b%(c)s%\n")
        args, _said = parse(*ENDPOINT, "--s3-key-file", path)
        self.assertEqual(args.s3_secret_key, "b%(c)s%")

    def test_a_key_in_the_environment_is_nobodys_business_without_an_endpoint(self):
        """A shell can hold the key of something else."""
        args, said = parse()
        self.assertEqual((args.s3_access_key, args.s3_secret_key, said), (None, None, ""))

    def test_on_the_command_line_they_work_and_one_line_warns(self):
        args, said = parse(*ENDPOINT, "--s3-access-key", "a", "--s3-secret-key", "b", "--token", "dummy")
        self.assertEqual((args.s3_access_key, args.s3_secret_key, args.token), ("a", "b", "dummy"))
        self.assertEqual(len(said.strip().splitlines()), 1, said)
        for part in ("WARNING", "--token", "--s3-access-key", "--s3-secret-key", "ps"):
            self.assertIn(part, said)
        self.assertNotIn("dummy", said)


class TestNeitherShows(KeyFile):
    def refused(self, *argv, part, environ=ENV):
        args, said = parse(*argv, environ=environ)
        self.assertIsNone(args, said)
        self.assertIn(part, said)
        for value in PLANTED:
            self.assertNotIn(value, said)
        return said

    def test_a_file_that_others_may_read_is_refused(self):
        for mode in (0o640, 0o604, 0o620):
            with self.subTest(mode=oct(mode)):
                self.refused(*ENDPOINT, "--s3-key-file", self.file(mode=mode), part="chmod 600")

    def test_a_file_that_is_not_one_is_refused_without_its_lines(self):
        for text in (f"aws_secret_access_key = {SECRET}\n", f"[default]\n{SECRET}\n",
                     f"[other]\naws_access_key_id = {KEY_ID}\naws_secret_access_key = {SECRET}\n",
                     f"[default]\naws_access_key_id = {KEY_ID}\n"):
            with self.subTest(text=text.split()[0]):
                self.refused(*ENDPOINT, "--s3-key-file", self.file(text), part="not an AWS credentials file")

    def test_a_file_that_is_not_there(self):
        self.refused(*ENDPOINT, "--s3-key-file", str(self.directory / "nothing"), part="nothing")

    def test_a_file_without_an_endpoint_is_a_mistake(self):
        self.refused("--s3-key-file", self.file(), part="--s3-endpoint")

    def test_a_misspelt_option_is_named_without_its_value(self):
        for argv in ((f"--s3-secretkey={SECRET}",), ("--s3-secretkey", SECRET), (f"--s3={SECRET}",), (f"--tok={TOKEN}",),
                     (SECRET,)):
            with self.subTest(argv=argv[0].split("=")[0][:14]):
                self.refused(*ENDPOINT, *argv, part="unrecognized argument")

    def test_half_a_key_and_no_token(self):
        half = {"AWS_ACCESS_KEY_ID": KEY_ID, "ALICE_CATALOG_TOKEN": TOKEN}
        self.refused(*ENDPOINT, part="AWS_SECRET_ACCESS_KEY", environ=half)
        self.refused(part="ALICE_CATALOG_TOKEN", environ={})


if __name__ == "__main__":
    unittest.main()
