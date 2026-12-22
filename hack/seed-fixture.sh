#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/cluster-names.sh
. hack/lib/cluster-names.sh
# Fixture seed for the kind integration proof: creates job_info, mon_jdls and
# trace in the kind landing DB (CNPG cluster `landingDb.name`, production name
# `landing`) and fills each with ~1000 synthetic rows.
#
# The TABLE DEFINITIONS are not written here: they are the collector's own, read
# from its running image, in ingest/tests/fixtures/collector_schema.sql (its
# header says how to refresh them). This script used to carry a hand-made copy
# without the collector's NOT NULLs, and the pipeline, tested against it, could
# not load a single real JDL. hack/tests/test_collector_schema.py fails if a
# definition turns up here again; ingest/tests/test_fixture.py runs this script
# against a real PostgreSQL and compares the result.
#
# Conventions of the generated VALUES (research/2026-07-12_ml-consumer-data-
# contract.md, "Production schema ground truth"): last_update is naive;
# laststatuschangetimestamp and the other timestamps are spread over 30 days so
# incremental extraction and retention have something to work on; full_jdl
# carries both LPMPassName and LPMPASSNAME spellings and 2 deliberately corrupt
# JDLs, so jdl.py's merge and its never-drop-a-row behaviour are exercised.
#
#     UNIT FIX (Plan 2 Task 4, provenance corrected by a later review): all
#     FIVE trace epoch columns (laststatuschangetimestamp, startedtimestamp,
#     finaltimestamp, runningtimestamp, savingtimestamp) are stored as epoch
#     MILLISECONDS in production. This is resolved from a LIVE PRODUCTION
#     sample, NOT from the brief (the brief documents no unit at all -- an
#     earlier version of this comment incorrectly attributed "bigint ms per
#     gen-1 Java convention" to the brief, which a P2T4 review flagged as
#     citation-free and fabricated). Ground truth: research/2026-07-12_ml-
#     consumer-data-contract.md, "Production schema ground truth" section,
#     epoch-unit bullet (controller-resolved live against production
#     2026-07-12): production sample laststatuschangetimestamp/
#     startedtimestamp/finaltimestamp = e.g. 1783848905000 vs
#     extract(epoch from now()) = 1783869017 -- three orders of magnitude
#     apart, i.e. milliseconds. runningtimestamp/savingtimestamp follow the
#     same system's convention (all five populated by the same gen-1
#     monitoring writer), though only the three above were directly
#     sampled live.
#
#     This fixture previously emitted `extract(epoch FROM ts)::bigint`
#     (epoch SECONDS) for ALL FIVE columns except laststatuschangetimestamp,
#     which alone had already been x1000'd in an earlier fix -- verified
#     empirically against the live kind fixture (sample value ~1.78e9, same
#     magnitude as `extract(epoch FROM now())`, not ~1.78e12 as a true ms
#     value would be). retention.py's trace-table cutoff predicate matches
#     real production semantics for laststatuschangetimestamp
#     (`to_timestamp(laststatuschangetimestamp / 1000.0)`); the remaining
#     four columns are not read by retention.py today but are aligned to
#     the same ms convention here (x1000) for one consistent story across
#     the fixture, matching production, rather than a per-column special
#     case.
#
# Runs via `kubectl exec -i` into the landing cluster's primary CNPG pod as the `postgres`
# superuser over the pod's local unix socket (PGHOST=/controller/run baked
# into the CNPG image's env -- verified interactively, Task 3): no password
# needed, and no credential ever touches this host script, matching the
# in-cluster-only credential flow convention already used by
# hack/lakekeeper-warehouse.sh. Tables are created/owned by mon_user (the
# ingest job's PG_URL role, per landing-db.yaml's bootstrap.initdb.owner) so
# the ingestion Workflow can read them without extra GRANTs.
#
# Idempotent: CREATE TABLE IF NOT EXISTS, then TRUNCATE + deterministic
# INSERT ... SELECT FROM generate_series (setseed() fixes the random() draws)
# -- reruns converge to the identical 1000-row fixture rather than
# accumulating duplicates. NOTE: idempotent means "converges to the same
# rows", not "column set is fixed" -- IF NOT EXISTS does not migrate an
# existing table's columns. A cluster seeded by an older version of this script
# (nullable full_jdl and site, no defaults) must have its PG fixture tables
# dropped before rerunning this script.
#
# In the lake no reset is needed after reseeding: the nightly reads every row
# written since the last one, and reseeding writes them all again.
#
# Namespace `datalake-storage` (Plan 5 Task 1 retargeted the landing cluster out of
# the old umbrella chart's dedicated `landing-db` namespace into the
# merged storage-tier namespace; Task 4 updated this script to follow).
#
# JDL field coverage (Plan 5 Task 4 finish -- apply-views was aborting with
# "mapped columns missing from live schema in lake.alice.mon_jdls_parsed":
# contract_columns.py's mapping was regenerated against ~147k REAL
# production JDLs (research/2026-07-13_production-data-dress-rehearsal.md)
# and now references 65 mapped + 38 real-passthrough jdl__ columns, but this
# fixture's JDL blob only ever grew the original 12 fixture-era fields, so
# most of those columns never existed live -- the subtractive-drift gate
# doing exactly its job, module docstring's "SUBTRACTIVE" case). Rather than
# hand-list the other 90 fields here (guaranteed to drift the next time
# contract_columns.py is regenerated), hack/jdl_fixture_fields.py derives
# them PROGRAMMATICALLY, straight from that module's own dicts, every seed
# run -- see that script's docstring for the full derivation (source-key
# spelling verified against the pinned dlt==1.28.2 normalizer) and why the
# two HardBins/MasterResubmitThreshold fields are deliberately left out.
EXTRA_JDL_FIELDS=$(python3 hack/jdl_fixture_fields.py)
COLLECTOR_SCHEMA=$(cat ingest/tests/fixtures/collector_schema.sql)

MD_PRIMARY=$(kubectl -n datalake-storage get cluster "$LANDING_DB" -o jsonpath='{.status.currentPrimary}')
kubectl -n datalake-storage exec -i "$MD_PRIMARY" -- psql -U postgres -d mon_data -v ON_ERROR_STOP=1 <<SQL
SELECT setseed(0.42);

$COLLECTOR_SCHEMA

ALTER TABLE job_info OWNER TO mon_user;
ALTER TABLE trace    OWNER TO mon_user;
ALTER TABLE mon_jdls OWNER TO mon_user;

TRUNCATE job_info, trace, mon_jdls;

INSERT INTO job_info (job_id, jdl_set, trace_set, status, job_submit_timestamp, last_update, site)
SELECT
  gs,
  true,
  (gs % 20 <> 0),
  (ARRAY['DONE','ERROR_V','ERROR_E','RUNNING','SAVED','KILLED'])[1 + gs % 6],
  extract(epoch FROM ts - ((gs % 6) || ' hours')::interval)::bigint,
  ts::timestamp,
  'ALICE::SITE_' || lpad((1 + gs % 25)::text, 2, '0')
FROM (
  SELECT gs, now() - ((gs % 30) || ' days')::interval - ((gs * 7 % 24) || ' hours')::interval AS ts
  FROM generate_series(1, 1000) gs
) t;

INSERT INTO trace (job_id, aliencpuefficiency, cputime, host, maxrss, cpuefficiency,
  finaltimestamp, masterjobid, pid, requestedcpus, requestedttl, runningtimestamp,
  savingtimestamp, startedtimestamp, walltime, maxvirt, site, laststatuschangetimestamp)
SELECT
  gs,
  round((50 + random() * 50)::numeric, 2),
  round((100 + random() * 36000)::numeric, 2),
  'wn' || lpad((1 + gs % 200)::text, 4, '0') || '.site.alice',
  200000 + (gs % 500000),
  round((50 + random() * 50)::numeric, 2)::text,
  (extract(epoch FROM ts - ((gs % 3) || ' hours')::interval) * 1000)::bigint,
  90000000 + gs,
  10000 + gs % 50000,
  1 + gs % 8,
  3600 + (gs % 5) * 1800,
  (extract(epoch FROM ts - ((gs % 5) || ' hours')::interval - interval '10 minutes') * 1000)::bigint,
  (extract(epoch FROM ts - ((gs % 3) || ' hours')::interval - interval '2 minutes') * 1000)::bigint,
  (extract(epoch FROM ts - ((gs % 5) || ' hours')::interval) * 1000)::bigint,
  (100 + (random() * 36000))::integer,
  400000 + (gs % 800000),
  'ALICE::SITE_' || lpad((1 + gs % 25)::text, 2, '0'),
  (extract(epoch FROM ts) * 1000)::bigint
FROM (
  SELECT gs, now() - ((gs % 30) || ' days')::interval - ((gs * 7 % 24) || ' hours')::interval AS ts
  FROM generate_series(1, 1000) gs
) t;

-- mon_jdls: job_id 501 and 502 are deliberately corrupt (truncated/garbled
-- JSON -- jdl.py must flag jdl_parse_ok=false and preserve full_jdl_raw,
-- never drop the row). All others alternate LPMPassName (even job_id) /
-- LPMPASSNAME (odd job_id) casing per the contract's documented defect;
-- jdl.py's LPM-casing coalesce (design spec section 4) merges both into the
-- canonical LPMPassName key at parse time. (No backticks and no literal
-- dollar-brace-name text in this heredoc -- it is now UNQUOTED so bash
-- expands both inside SQL comments too, not just SQL code; a backtick pair
-- would be command-substituted before psql ever sees it, same gotcha
-- hack/kind-verify.sh's trino-query-probe heredoc documents.)
INSERT INTO mon_jdls (job_id, lpmjobtypeid, full_jdl)
SELECT
  gs,
  'LPMJT_' || lpad((1 + gs % 15)::text, 3, '0'),
  CASE
    WHEN gs = 501 THEN '{"TTL": "3600", "CPUCores": not valid json here'
    WHEN gs = 502 THEN '{"TTL": "1800", "CPUCores": "2", "Executable": "/alice/bin/aliroot"'
    -- Hand-authored core (12 fields incl. the LPM split-casing pair) ||
    -- the 90 auto-derived fields from hack/jdl_fixture_fields.py (module
    -- comment above, "JDL field coverage") = 102 total top-level JDL keys,
    -- matching the dress rehearsal's live production census exactly.
    ELSE (jsonb_build_object(
      'TTL', (3600 + (gs % 5) * 600)::text,
      'CPUCores', (1 + gs % 8)::text,
      'CPULimit', (1.0 + (gs % 8))::text,
      'Executable', '/alice/bin/aliroot',
      'JobTag', 'prod_2026',
      'User', 'alidaq',
      'PWG', (ARRAY['PWGPP','PWGZZ','PWGCF','PWGHF'])[1 + gs % 4],
      'Packages', jsonb_build_array('AliPhysics::vAN-2026' || lpad((gs % 12 + 1)::text, 2, '0') || '01-1'),
      CASE WHEN gs % 2 = 0 THEN 'LPMPassName' ELSE 'LPMPASSNAME' END,
      'pass' || (1 + gs % 3),
      'CollisionSystem', (ARRAY['pp','PbPb','pPb'])[1 + gs % 3],
      'Requirements', 'member(other.GridPartitions,"alice")',
      'MemorySize', (2000 + gs % 4 * 500)::text
    ) || $EXTRA_JDL_FIELDS)::text
  END
FROM generate_series(1, 1000) gs;

SELECT 'job_info' AS table_name, count(*) FROM job_info
UNION ALL SELECT 'trace', count(*) FROM trace
UNION ALL SELECT 'mon_jdls', count(*) FROM mon_jdls;
SQL
echo "seed-fixture.sh: OK"
