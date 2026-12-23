"""Our side of the database: the indexes, and what they do to the collector's writes."""

from __future__ import annotations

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
