#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/cluster-names.sh
. hack/lib/cluster-names.sh
# Fixture seed for Plan 2 Task 3's kind integration proof: creates job_info,
# mon_jdls, trace in the kind landing DB (CNPG cluster `landingDb.name`, production name `landing`) with ~1000 synthetic rows
# per table, matching PRODUCTION'S ACTUAL SHAPES per research/2026-07-12_
# ml-consumer-data-contract.md's "Production schema ground truth" section
# (verified live 2026-07-12 against information_schema on mon_data --
# authoritative over the earlier de-facto-contract-only column list):
#   job_info (7 cols): job_id bigint, jdl_set bool, trace_set bool,
#     status text, job_submit_timestamp bigint (epoch), last_update
#     timestamp WITHOUT time zone (naive -- NOT timestamptz; see
#     ingest/src/alice_ingest/pipeline.py's module docstring for why the
#     aware/naive distinction matters for incremental pushdown), site
#     varchar.
#   trace (EXACTLY the 18 production columns, review fix -- a prior version
#     of this fixture added a fictitious `last_update timestamptz` column
#     that does not exist in production and does not match the pipeline's
#     actual incremental hint): job_id, aliencpuefficiency numeric, cputime
#     numeric, host text, maxrss bigint, cpuefficiency text, finaltimestamp
#     bigint (epoch), masterjobid bigint, pid bigint, requestedcpus integer,
#     requestedttl bigint, runningtimestamp bigint (epoch), savingtimestamp
#     bigint (epoch), startedtimestamp bigint (epoch), walltime integer,
#     maxvirt bigint, site text, laststatuschangetimestamp bigint (epoch --
#     this is trace's incremental cursor per pipeline.py's build_trace_source;
#     values spread over the same 30-day window as the other timestamps so
#     the incremental extraction actually has variance to exercise across
#     reruns/retention, not a single constant.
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
#   mon_jdls (3 cols, not 2 -- review fix, ground truth doc corrected the
#     brief's original 2-col assumption): job_id bigint, lpmjobtypeid
#     varchar, full_jdl text -- full_jdl includes JDL text with BOTH
#     LPMPassName and LPMPASSNAME casings (contract's documented mixed-case
#     quality defect, now merged at ingestion by ingest/src/alice_ingest/
#     jdl.py's LPM-casing coalesce -- design spec section 4) and 2
#     deliberately corrupt (unparseable) JDLs, so jdl.py's never-drop-a-row
#     behavior gets exercised end to end.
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
# existing table's columns. A cluster seeded by a pre-review version of this
# script (with trace.last_update, mon_jdls's old 2-col shape) must have its
# PG fixture tables dropped before rerunning this script so CREATE TABLE
# actually re-lays-out the production-parity schema.
#
# LAKE-SIDE EQUIVALENT of the caveat above (Plan 5 Task 4 finish, live-
# caught 2026-08-06): re-seeding alone does NOT make an already-ingested
# mon_jdls's new/changed JDL fields show up in `lake.alice.mon_jdls_parsed`.
# `pipeline.py`'s mon_jdls resource uses `job_id` itself as the dlt
# incremental cursor (merge/upsert on primary_key="job_id") -- this
# fixture's job_ids are always the deterministic 1..1000, so on a cluster
# that has already ingested once, the cursor sits at 1000 and a plain rerun
# of `run-nightly` sees no job_id above it and loads NOTHING, no matter how
# the JSON body of those same 1000 rows changed. Any time this fixture's
# JDL field set changes (this script, or hack/jdl_fixture_fields.py's
# output, or contract_columns.py upstream), run `hack/reset-pipeline.sh
# --yes` FIRST to wipe the Iceberg tables + dlt's own S3-side bookkeeping,
# THEN reseed, THEN ingest -- a fresh `make kind-up` has no watermark yet
# and does not need this. Reasoned from pipeline.py's `primary_key="job_id"`
# + `dlt.sources.incremental("job_id", ...)` (not separately reproduced by
# deliberately skipping the reset step -- this fix's own verification run
# always did reset-then-reseed-then-ingest, per docs/runbooks/ingestion-
# pipeline.md's "Reset procedure"); skipping the reset risks silently
# leaving apply-views failing on the exact subtractive-drift gate this
# fixture enrichment exists to close (module docstring below).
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
EXTRA_JDL_FIELDS=$(python3 "$(dirname "$0")/jdl_fixture_fields.py")

MD_PRIMARY=$(kubectl -n datalake-storage get cluster "$LANDING_DB" -o jsonpath='{.status.currentPrimary}')
kubectl -n datalake-storage exec -i "$MD_PRIMARY" -- psql -U postgres -d mon_data -v ON_ERROR_STOP=1 <<SQL
SELECT setseed(0.42);

CREATE TABLE IF NOT EXISTS job_info (
  job_id                 bigint PRIMARY KEY,
  jdl_set                boolean,
  trace_set              boolean,
  status                 text,
  job_submit_timestamp   bigint,
  last_update            timestamp,
  site                   varchar
);

CREATE TABLE IF NOT EXISTS trace (
  job_id                       bigint PRIMARY KEY,
  aliencpuefficiency           numeric,
  cputime                      numeric,
  host                         text,
  maxrss                       bigint,
  cpuefficiency                text,
  finaltimestamp               bigint,
  masterjobid                  bigint,
  pid                          bigint,
  requestedcpus                integer,
  requestedttl                 bigint,
  runningtimestamp             bigint,
  savingtimestamp              bigint,
  startedtimestamp             bigint,
  walltime                     integer,
  maxvirt                      bigint,
  site                         text,
  laststatuschangetimestamp    bigint
);

CREATE TABLE IF NOT EXISTS mon_jdls (
  job_id        bigint,
  lpmjobtypeid  varchar,
  full_jdl      text
);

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
