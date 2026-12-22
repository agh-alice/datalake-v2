-- The landing tables exactly as the MLClient collector creates them.
--
-- Source: the CREATE TABLE statements inside the collector image, read from the
-- running container on 2026-12-22. Do not "tidy" this file: its only job is to
-- be what production has.
-- collector-image: groundnuty/mlclient@sha256:6a254de3263160ada63b9ecf9ab9e601a38950081acd22579241e4b7390ca06d
--
-- Used by hack/seed-fixture.sh (the kind fixture) and by the ingest tests.
-- hack/tests/test_collector_schema.py fails when any of these drift apart: this
-- file, the seed script, the chart's own CREATE TABLE for mon_jdls
-- (envs/prod/orchestration/templates/mlclient.yaml), or the collector image
-- pinned in envs/prod/orchestration/values.yaml. After an image bump, read the
-- statements out of the new image, update this file, then the digest above.
CREATE TABLE IF NOT EXISTS mon_jdls (
  job_id bigint NOT NULL,
  LPMJobTypeID varchar(255),
  full_jdl text NOT NULL
);

CREATE TABLE IF NOT EXISTS job_info (
  job_id bigint PRIMARY KEY,
  jdl_set boolean DEFAULT false,
  trace_set boolean DEFAULT false,
  status text DEFAULT NULL,
  job_submit_timestamp bigint,
  last_update timestamp DEFAULT now(),
  site varchar(255) NOT NULL
);

CREATE TABLE IF NOT EXISTS trace (
  job_id bigint PRIMARY KEY,
  aliEnCpuEfficiency decimal,
  cpuTime decimal,
  host text,
  maxRSS bigint,
  cpuEfficiency text,
  finalTimestamp bigint,
  masterJobID bigint,
  pid bigint,
  requestedCPUs int,
  requestedTTL bigint,
  runningTimestamp bigint,
  savingTimestamp bigint,
  startedTimestamp bigint,
  wallTime int,
  maxVirt bigint,
  site text,
  lastStatusChangeTimestamp bigint
);
