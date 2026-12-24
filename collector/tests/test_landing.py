"""Our side of the database: the indexes, and what they do to the collector's writes."""

from __future__ import annotations

import re

import psycopg2
import rig

LOOKS = (rig.REPO / "collector/src/Fetcher.java").read_text()


def test_indexes_serve_the_looks_and_leave_the_collectors_updates_cheap(server, landing):
    landing.execute(
        "INSERT INTO job_info (job_id, site, jdl_set, trace_set, status, last_update) "
        "SELECT i, 'x', i % 100 <> 0, i % 100 <> 0, CASE WHEN i % 100 = 1 THEN 'ERROR_E' ELSE 'DONE' END, now() - interval '10 min' FROM generate_series(1, 100000) i"
    )
    landing.execute("VACUUM ANALYZE job_info")
    for missing, index in (
        ("jdl_set IS FALSE", "job_info_no_jdl_idx"),
        ("trace_set IS FALSE", "job_info_no_trace_idx"),
        ("trace_set IS TRUE AND status IS DISTINCT FROM 'DONE'", "job_info_not_done_idx"),
    ):
        assert missing in LOOKS, "not what the program asks"
        plan = "\n".join(r[0] for r in landing.rows(f"EXPLAIN SELECT job_id, 0 FROM job_info WHERE {missing} AND last_update > now() - '1 day'::interval"))
        assert index in plan, plan
    # HOT: an update that needs no change of any index. One look at last_update in an index, and there are none.
    landing.execute("ALTER TABLE job_info SET (fillfactor = 50)")
    landing.execute("VACUUM FULL job_info")
    landing.execute("INSERT INTO job_info (job_id, site) SELECT generate_series(1, 1000), 'x' ON CONFLICT (job_id) DO UPDATE SET last_update = now()")
    landing.execute("SELECT pg_stat_force_next_flush()")
    ((updated, hot),) = landing.rows("SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'job_info'")
    assert (updated, hot) == (1000, 1000)


def test_index_script_can_run_again_and_replaces_a_broken_index(server, landing):
    rig.psql(landing, rig.INDEXES)
    with_oid = "SELECT indexrelid, indisvalid FROM pg_index WHERE indexrelid = 'job_info_no_jdl_idx'::regclass"
    ((oid, valid),) = landing.rows(with_oid)
    assert valid
    admin = server.connect(landing.name, "postgres")
    admin.cursor().execute(f"UPDATE pg_index SET indisvalid = false WHERE indexrelid = {oid}")  # as after an interrupted CREATE INDEX CONCURRENTLY
    admin.close()
    rig.psql(landing, rig.INDEXES)
    ((new_oid, valid),) = landing.rows(with_oid)
    assert valid and new_oid != oid


def test_the_collectors_sign_of_life(server, landing):
    """The probe in mlclient.yaml and the metric for LandingWritesStalled. HOT updates were neither: while anybody holds a
    snapshot, as the nightly does, there are hardly any (98% before, 4% after a minute, on the real table)."""
    probe = re.search(r'"(select exists \(.*?)"', (rig.REPO / "envs/prod/orchestration/templates/mlclient.yaml").read_text())[1]
    count = re.search(r"query: (SELECT count.*)", (rig.REPO / "envs/prod/storage/templates/landing-metrics.yaml").read_text())[1]
    admin = server.connect(landing.name, "postgres")
    exporter = admin.cursor()
    exporter.execute("CREATE ROLE exporter IN ROLE pg_monitor; SET ROLE exporter")

    def signs():
        exporter.execute(count)
        return landing.rows(probe)[0][0], exporter.fetchone()[0]

    landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT generate_series(1, 1000), 'x', now() - interval '2 min'")
    nightly = server.connect(landing.name, "postgres")
    nightly.autocommit = False
    nightly.cursor().execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM job_info")
    landing.execute("UPDATE job_info SET jdl_set = true, trace_set = true, status = 'DONE'")  # the fetcher
    assert signs() == (False, 0)
    # the collector, with the oldest job number there is
    landing.execute("INSERT INTO job_info (job_id, site) VALUES (1, 'x') ON CONFLICT (job_id) DO UPDATE SET last_update = now()")
    assert signs() == (True, 1)
    # The table grows by a million a day, so neither may read more than the newest 100,000 of it. An index scan, not a sort.
    landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT generate_series(1001, 400000), 'x', now() - interval '2 min'")
    landing.execute("ANALYZE job_info")
    for query in (probe, count):
        plan = "\n".join(row[0] for row in landing.rows(f"EXPLAIN ANALYZE {query}"))
        assert "Index Scan Backward using job_info_pkey" in plan and "Seq Scan" not in plan and "rows=100000" in plan, plan
    assert signs() == (False, 0), "the oldest job of 400,000 does not count"
    nightly.close()
    admin.close()


def test_a_vanished_fetcher_loses_its_lock_after_a_minute(server, landing):
    """Linux goes by tcp_user_timeout where it is set, as in our database, and not by the number of keepalives."""
    source = (rig.REPO / "collector/src/Landing.java").read_text()
    options = "".join(re.findall(r'"([^"]*)"', re.search(r'"options", (.*?)\);', source, re.S)[1]))
    conn = psycopg2.connect(host="127.0.0.1", port=server.port, dbname=landing.name, user="mon_user", options=options)
    cur = conn.cursor()
    values = {}
    for name in ("idle", "interval", "count"):
        cur.execute(f"SHOW tcp_keepalives_{name}")
        values[name] = int(cur.fetchone()[0])
    cur.execute("SELECT setting::int FROM pg_settings WHERE name = 'tcp_user_timeout'")
    ((after,),) = cur.fetchall()
    conn.close()
    assert after == 1000 * (values["idle"] + values["interval"] * values["count"]) == 60_000
