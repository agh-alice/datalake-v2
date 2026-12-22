"""hack/seed-fixture.sh, run for real against a real PostgreSQL: the database it
leaves behind must have the collector's tables, and the pipeline must be able to
load it. (The kind harness runs the same script through kubectl; here a stand-in
`kubectl` hands its SQL to the test server.)"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from alice_ingest import pipeline
from alice_ingest.contract_columns import MON_JDLS_PARSED_COLUMNS, MON_JDLS_PARSED_PASSTHROUGH

REPO_ROOT = Path(__file__).resolve().parents[2]

KUBECTL = """#!/bin/sh
case "$*" in
  *"get cluster"*) echo landing-1 ;;
  *" exec "*)
    while [ "$1" != psql ]; do shift; done; shift
    exec "$PG_BIN/psql" -h 127.0.0.1 -p "$PG_PORT" $(echo "$@" | sed "s/-d mon_data/-d $PG_DATABASE/") ;;
  *) echo "unexpected: kubectl $*" >&2; exit 1 ;;
esac
"""

TABLES_SQL = """
SELECT c.table_name, c.column_name, c.data_type, c.character_maximum_length, c.is_nullable, c.column_default,
       EXISTS (SELECT 1 FROM information_schema.key_column_usage k
               WHERE k.table_name = c.table_name AND k.column_name = c.column_name) AS is_key
FROM information_schema.columns c WHERE c.table_schema = 'public'
ORDER BY c.table_name, c.ordinal_position
"""


def seed(database, tmp_path):
    kubectl = tmp_path / "bin" / "kubectl"
    kubectl.parent.mkdir()
    kubectl.write_text(KUBECTL)
    kubectl.chmod(0o755)
    subprocess.run(
        [REPO_ROOT / "hack" / "seed-fixture.sh"],
        check=True,
        env={
            **os.environ,
            "PATH": f"{kubectl.parent}:{os.environ['PATH']}",
            "PG_BIN": str(database.server.bin),
            "PG_PORT": str(database.server.port),
            "PG_DATABASE": database.name,
        },
    )


def test_seeded_database_is_the_collectors_and_loads(postgres, landing, lake, tmp_path):
    with postgres.database(tables=False) as seeded:
        seed(seeded, tmp_path)

        assert seeded.rows(TABLES_SQL) == landing.rows(TABLES_SQL)
        assert seeded.rows("SELECT count(*) FROM mon_jdls") == [(1000,)]

        assert pipeline.run_nightly(seeded.env) == 0

    served = lake.rows("mon_jdls_parsed")
    assert len(served) == len(lake.rows("job_info")) == len(lake.rows("trace")) == 1000
    assert sorted(row["job_id"] for row in served if not row["jdl_parse_ok"]) == [501, 502]
    # every column the contract views select exists (views.py's subtractive drift)
    selected = {name for name in MON_JDLS_PARSED_COLUMNS.values() if name} | set(MON_JDLS_PARSED_PASSTHROUGH)
    assert selected <= set(served[0])
