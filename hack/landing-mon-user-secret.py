#!/usr/bin/env python3
"""Print the source Secret `landing-mon-user` with a fresh random password.

    python3 hack/landing-mon-user-secret.py | kubectl create -f -     # first time
    python3 hack/landing-mon-user-secret.py | kubectl replace -f -    # new password

Two values that must belong together: `password`, for the clients, and
`password-scram`, the verifier PostgreSQL stores. 256 rounds instead of the usual
4096, because the collector logs in ~9 times a second (docs/runbooks/mlclient.md,
section 3). That is only safe for a password nobody can guess, so this script
generates it and does not accept one. Do not run it without the pipe.
"""

import base64
import hashlib
import hmac
import json
import secrets
import sys


def scram_verifier(password: str, rounds: int, salt: bytes) -> str:
    """RFC 5803, as in pg_authid.rolpassword. ASCII passwords only."""
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("ascii"), salt, rounds)
    stored = hashlib.sha256(hmac.digest(salted, b"Client Key", "sha256")).digest()
    server = hmac.digest(salted, b"Server Key", "sha256")
    b64 = lambda raw: base64.b64encode(raw).decode()  # noqa: E731
    return f"SCRAM-SHA-256${rounds}:{b64(salt)}${b64(stored)}:{b64(server)}"


def main() -> None:
    if sys.stdout.isatty():
        sys.exit("this prints a password: pipe it into kubectl (see the top of the file)")
    password = secrets.token_hex(32)
    print(json.dumps({
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {"name": "landing-mon-user", "namespace": "eso-secret-source-datalake"},
        "stringData": {
            "username": "mon_user",
            "password": password,
            "password-scram": scram_verifier(password, 256, secrets.token_bytes(16)),
        },
    }))


if __name__ == "__main__":
    main()
