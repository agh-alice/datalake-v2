-- For the job details fetcher (docs/runbooks/job-details-fetcher.md), run by psql before it starts.
-- Which jobs have no JDL, which no trace, and which have one but may be started again: without these
-- every look reads the whole table. CONCURRENTLY: the collector goes on writing.
--
-- None of them mentions last_update, on purpose: the collector changes it ~530 times a second, and an
-- index on it would make each change several times as expensive (no HOT updates). collector/tests check it.

-- CloudNativePG reads its metrics as a member of pg_monitor, which may not read tables. One of them counts
-- the jobs the collector has heard of (landing-metrics.yaml in the storage chart).
GRANT SELECT ON job_info TO pg_monitor;

-- An index whose creation was interrupted stays behind, broken.
SELECT format('DROP INDEX CONCURRENTLY %I', c.relname)
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE c.relname IN ('job_info_no_jdl_idx', 'job_info_no_trace_idx', 'job_info_not_done_idx') AND NOT i.indisvalid
\gexec
CREATE INDEX CONCURRENTLY IF NOT EXISTS job_info_no_jdl_idx ON job_info (job_id) WHERE jdl_set IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS job_info_no_trace_idx ON job_info (job_id) WHERE trace_set IS FALSE;
CREATE INDEX CONCURRENTLY IF NOT EXISTS job_info_not_done_idx ON job_info (job_id) WHERE trace_set IS TRUE AND status IS DISTINCT FROM 'DONE';
