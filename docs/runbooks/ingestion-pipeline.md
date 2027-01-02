# Runbook: the alice-ingest pipeline

Operator's guide to `ingest/` -- the nightly landing-PostgreSQL -> Apache
Iceberg (Lakekeeper REST) pipeline (Plan 2). Source of truth for everything
below is `ingest/src/alice_ingest/pipeline.py`'s module docstring plus
`retention.py`'s docstring; this runbook restates and organizes that, it
does not supersede it -- if the two ever disagree, the code docstrings win
and this file is stale.

See also: `docs/runbooks/backfill.md` (re-reading rows by hand), the
design doc (`deliverables/2026-07-12-datalake-v2-design.md`, section 4,
"Served data contract").

## 1. Architecture

```mermaid
flowchart LR
    subgraph landing-db [landing-db namespace: PG landing DB]
        PG[(mon_data:\njob_info, trace, mon_jdls, trace_usage, trace_text, job_status_changes, job_counts, site_names)]
    end
    subgraph external [external]
        SS[alimonitor.cern.ch\nSite Sonar, a .out.xz file a day]
    end
    subgraph argo-workflows [datalake-orchestration namespace]
        CW1[CronWorkflow\ningest-nightly\n02:00 daily]
        CW2[CronWorkflow\ningest-sitesonar\n23:30 daily]
        CW3[CronWorkflow\ningest-maintenance\n12:00 Sunday]
        RN["run-nightly\n(job_info, trace, mon_jdls, trace_usage)"]
        RE["run-events\n(job_status_changes, job_counts, site_names)"]
        RT["run-texts\n(trace_text)"]
        RS[run-sitesonar]
        RR[run-retention]
        CF[check-freshness]
        RM[run-maintenance]
        RTM[run-trino-maintenance]
    end
    subgraph lakekeeper [lakekeeper namespace]
        LK[Lakekeeper\nIceberg REST catalog]
    end
    subgraph minio [minio namespace, kind only]
        S3[(MinIO\nwarehouse/lakekeeper-warehouse/alice/...)]
    end
    subgraph trino [trino namespace]
        TR[Trino\nlake + landing catalogs]
        CV[lake.contract.*\nviews -- apply-views, end of every nightly]
    end

    PG -->|connectorx / sqlalchemy\nvia dlt sql_database| RN
    PG -->|connectorx| RT
    PG -->|read-only, landing_ro role| TR
    SS -->|HTTP| RS
    CW1 --> RN --> RE --> RT --> RR
    RT --> CF
    CW2 --> RS
    CW3 --> RM --> RTM
    RN -->|dlt destination=filesystem\ntable_format=iceberg| LK
    RS -->|pyiceberg, a commit a file| LK
    RT -->|dlt, as run-nightly| LK
    RM -->|expire_snapshots| LK
    RR -->|pyiceberg REST scan\npresence check| LK
    RTM -->|OPTIMIZE, expire_snapshots,\nremove_orphan_files| LK
    CF -->|max committed_at\nper $snapshots| TR
    LK -->|storage-profile| S3
    RN -.->|writes data+metadata\nAND _dlt_* bookkeeping| S3
    TR -->|iceberg REST| LK
    LK -.->|CREATE OR REPLACE VIEW| CV
```

The job tables (`run-nightly`, `run-texts`) are written through dlt's
`destination="filesystem"` + `table_format="iceberg"` + `[iceberg_catalog]`
REST config pointed at Lakekeeper (`pipeline.py`'s `configure_dlt()`) --
dlt talks to Lakekeeper's REST catalog for table create/commit, and writes
Parquet data files + Iceberg metadata directly to the S3-compatible bucket
Lakekeeper's storage-profile points at (MinIO on kind, Cyfronet S3 in
production -- no MinIO namespace exists on cyfronet, see
`docs/runbooks/bootstrap-cyfronet.md`). `run-retention`, `run-maintenance`,
and `check-freshness` read the catalog directly via `pyiceberg`/Trino (no
dlt involved on those paths).

**The query layer (Plan 3): Trino, contract views, extraction.** Trino
(`apps/infra/trino.yaml`, chart 1.40.0/appVersion 476 -- kind-only pin, see
that file's comment) serves two catalogs: `lake` (Iceberg REST -> Lakekeeper,
S3 credentials vended on kind, a static key in production; the same tables this
pipeline writes) and `landing`
(PostgreSQL federation -> the landing cluster, `landing` in production,
read-only role `landing_ro`, created declaratively by the landing CNPG
`Cluster` itself -- the dual-run comparison surface Plan 4 needs). A
dedicated schema, `lake.contract`, holds views restoring the ML consumer's
original dtypes-contract column spellings (`LPMPassName`, `TTL`, `Packages`,
...) over the dlt-normalized `alice.*` tables (`jdl__lpm_pass_name`,
`jdl__ttl`, `jdl__packages`, ...) -- built by `ingest/src/alice_ingest/
views.py`, applied via `alice-ingest apply-views` (idempotent `CREATE OR
REPLACE VIEW`; `--strict` exits 2 on drift between the static
`contract_columns.py` mapping and live `jdl__*` columns -- Plan 4's cutover
gate). It is the last step of every `ingest-nightly`, so that a broken contract is
noticed; on an empty lake `ingest.allowUnseenFields` lets it work before every JDL
field has been seen (`docs/runbooks/bootstrap-cyfronet.md` §8.7). On kind
`hack/run-ingest-once.sh` also runs it by hand after `run-nightly`. Weekly maintenance's Trino half
(`run-trino-maintenance`, `TRINO_MAINTENANCE_RETENTION_THRESHOLD`) is the
load-bearing physical file GC pyiceberg 0.11.1 cannot do on its own (section
2's env-var table; `maintenance.py`'s module docstring has the full
verification trail). Nightly's `check-freshness` step is the data-layer half
of design D11 staleness (section 2, `FRESHNESS_MAX_AGE_HOURS`). For
consumer-side extraction (the DuckDB replacement for the old Dremio Flight
script), see `docs/runbooks/ml-extraction.md`.

## 2. Env-var contract

Only `PG_URL`, `S3_ACCESS_KEY` and `S3_SECRET_KEY` are secret. The steps get those
three from the Secret `ingest-env` (`envFrom`;
`envs/prod/orchestration/templates/external-secrets.yaml`). Everything else is
plain `env` from Git, `envs/prod/orchestration/values.yaml`: `ingest.settings`
(on kind, `values-kind-s3.yaml` over it), `ingest.retentionDays` and
`ingest.sitesonarLimit` and `ingest.sitesonarSkip`. A change there is a pull request, and the next run goes
by it. A pod started by hand has to be given both: `hack/try-ingest.sh` takes the
settings from your checkout, while `hack/run-ingest-once.sh`,
`hack/reset-pipeline.sh` and `hack/kind-verify.sh` copy the deployed nightly's
(`hack/lib/ingest-env.sh`).

Required (pipeline exits non-zero via `SystemExit` at startup if any are
missing -- `pipeline.py`'s `_REQUIRED_ENV_VARS` / `_check_required_env`):

| Var | Meaning | kind value |
|---|---|---|
| `PG_URL` | landing PostgreSQL connection string (the landing cluster); with a trace a step adds its `application_name` (section 10). **No option with a space in it** (`options=-c%20...`): the load writes the address anew on its way, and the space arrives as `+` | CNPG `landing-app` secret's `uri` |
| `S3_ENDPOINT` | S3-compatible endpoint | `http://minio.minio.svc:9000` |
| `S3_ACCESS_KEY` | S3 access key id; from the remote Secret `lake-s3`, not `ingest-env` | `minio-creds` Secret |
| `S3_SECRET_KEY` | S3 secret access key; likewise | `minio-creds` Secret |
| `S3_BUCKET` | bucket **+ Lakekeeper storage-profile key-prefix** backing the warehouse -- NOT just the bucket name (that gives an InvalidLocation error). The compute chart's `global.lake` has the same pair; on kind `hack/lib/warehouse-config.sh` | `warehouse/lakekeeper-warehouse` |
| `LAKEKEEPER_URI` | Lakekeeper base URI, no `/catalog` suffix (appended by the code) | `http://lakekeeper.datalake-storage.svc:8181` |
| `LAKEKEEPER_WAREHOUSE` | Lakekeeper warehouse name | `default` |

Optional, with defaults:

| Var | Default | Consumed by |
|---|---|---|
| `TRINO_URI` | none -- required, but checked per-command rather than at pipeline startup (final review R1; NOT in `pipeline.py`'s `_REQUIRED_ENV_VARS`) | `maintenance.py`'s `run_trino()`/`run_freshness_check()` (`run-trino-maintenance`, `check-freshness`) and `views.py`'s `run()` (`apply-views`) -- each raises its own `SystemExit: required env var TRINO_URI is not set` the first time it needs a `TrinoClient`, since those three commands are the only ones that talk to Trino; `run-nightly`/`run-retention`/`run-maintenance` never touch it. |
| `S3_REGION` | `local-01` | `pipeline.py`, `retention.py` (any non-empty string satisfies the S3 SDK; MinIO ignores it) |
| `RETENTION_DAYS` | `14` (owner decision 2026-07-12) | `retention.py`, and `run-nightly` for the rows it reads again. The CronWorkflow sets it from `ingest.retentionDays`. |
| `SITESONAR_URL` | `http://alimonitor.cern.ch/download/kalana/` | `sitesonar.py`: the directory page with the files |
| `SITESONAR_SINCE` | `2026-12-24` | `sitesonar.py`: files made before this day (UTC) are not read. The first file holds each host's newest measurement before the 25th. |
| `SITESONAR_SKIP` | none | `sitesonar.py`: epochs of files that are left out, separated by commas (section 5e). The chart's `ingest.sitesonarSkip`, in quotes. |
| `SITESONAR_LIMIT` | unset (no limit) | `sitesonar.py`: at most so many files that add rows in one `run-sitesonar`, the oldest of those the lake lacks first; `--limit` wins if both are given. The CronWorkflow always sets it, from `ingest.sitesonarLimit` (7). |
| `MAINTENANCE_OLDER_THAN_DAYS` | `7` | `maintenance.py` (snapshot-expiry cutoff, distinct from `RETENTION_DAYS`) |
| `RUN_NAME`, `IMAGE` | the pod's name; none | the step's row in the logbook (section 9) and Trino's `X-Trino-Client-Tags`. The chart gives every step `{{workflow.name}}` and its image; `hack/try-ingest.sh` its own name, and the image with the commit whose source it lays over it. |
| `TRACES_URL` | none: no trace | where the step's spans go (section 10); the chart's `ingest.tracesUrl`. `DEPLOYMENT_ENVIRONMENT` (`ingest.environment`) and `POD_NAMESPACE` name where on each span. `OTEL_SDK_DISABLED=true`, the SDK's own switch, turns the trace off too, with one line. Our own variable: Argo's controller puts `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` into every step, for gRPC, and the pipeline sends over HTTP. `OTEL_SERVICE_NAME` names the service, `TRACEPARENT` (Argo's) the span to go under. |
| `TRINO_MAINTENANCE_RETENTION_THRESHOLD` | `7d` | `maintenance.py`'s `run_trino()` (Trino `expire_snapshots`/`remove_orphan_files` retention arg -- `7d` sits exactly at Trino's connector-enforced minimum, see `maintenance.py`'s module docstring, "Retention floor") |
| `MAINTENANCE_FORCE` | unset | `maintenance.py`'s `run_trino()` -- set to `1` to skip the P3T3 review Important 1 nightly-vs-maintenance overlap guard (`check_nightly_overlap_guard()`) and proceed with Trino maintenance regardless of whether `ingest-nightly` is currently Running. An operator's explicit "I know what I'm doing" override for a manual trigger (e.g. after confirming nightly is idle, or accepting the Iceberg-OCC-mediated conflict risk for a one-off run); the guard itself already fails open (proceeds with a warning) if the Kubernetes API is unreachable, so this var is for a KNOWN-running nightly, not a broken guard. |
| `FRESHNESS_MAX_AGE_HOURS` | `26` | `maintenance.py`'s `run_freshness_check()` (`check-freshness`): how old the latest commit of each table, and the newest row of `job_info` and `trace`, may be. Default `26` = the 24h nightly cadence plus a 2h buffer, matching `IcebergIngestStale`'s window in `envs/prod/orchestration/templates/datalake-alerts.yaml`. |
| `NIGHT_BEGAN` | unset | `check-freshness`: when this night began, RFC 3339. The `ingest-nightly` workflow sets it to its own creation time. Jobs quiet since 15 minutes before have to be in the lake. Unset (a run by hand): the clock says which scheduled night is over, 8 hours after its 02:00 start (`completeness.py`). |

For a run by hand only (`docs/runbooks/backfill.md`):

| Var | Effect | Format |
|---|---|---|
| `INGEST_REREAD_SINCE` | this `run-nightly` or `run-texts` also re-reads every row of jobs with `last_update` at or after this time | ISO date/date-time, **naive**, e.g. `2026-12-15` or `2026-12-15T06:00:00` |

## 3. Running each subcommand manually

The image's `ENTRYPOINT` is `alice-ingest`; every subcommand below is
`alice-ingest <command>` inside a pod with `envFrom: [{secretRef: {name:
ingest-env}}]` and the settings of section 2 as `env`, under the
`pipeline-runner` ServiceAccount, in the `datalake-orchestration` namespace --
same shape as `hack/run-ingest-once.sh` (which does exactly this for
`run-nightly`) and `hack/kind-verify.sh`'s probes.

> **Never run `run-sitesonar` with `images.ingest`.** That image is the nightly's and is older than the list of fields:
> its import keeps every field of a file, whatever a host's environment holds. By hand, `run-sitesonar` takes
> `images.ingestSitesonar` (only once it is pinned), or `hack/try-ingest.sh run-sitesonar`, which runs your checkout's
> code.

Ad hoc example, `check-freshness`, which writes nothing:

```bash
. hack/lib/ingest-env.sh
IMAGE=$(yq -r '.images.ingest' envs/prod/orchestration/values.yaml)
kubectl -n datalake-orchestration create -o name -f - <<EOF
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata: {generateName: ingest-manual-}
spec:
  serviceAccountName: pipeline-runner
  entrypoint: main
  ttlStrategy: {secondsAfterCompletion: 3600}
  templates:
    - name: main
      container:
        image: $IMAGE
        envFrom: [{secretRef: {name: ingest-env}}]
        env: $(ingest_env)
        args: ["check-freshness"]
EOF
```

Poll/logs the same way `hack/run-ingest-once.sh` does (`kubectl get
workflow.argoproj.io/<name> -o jsonpath='{.status.phase}'`, then `kubectl
logs <name> -c main` -- **not** `kubectl logs workflow.argoproj.io/<name>`,
which fails: `kubectl logs` doesn't resolve the Workflow kind, only the pod
Argo names after it).

Commands:

- `run-nightly` -- job_info, trace, mon_jdls (-> `mon_jdls_parsed`) and
  `trace_usage`, each in slices of up to 500,000 rows (JDLs: 50,000), every slice
  a `pipeline.run()` call and one Iceberg commit of its own; merge/upsert write
  disposition. `trace_usage` is the collector's table of how each job used CPU,
  memory and disk; where `landing` does not have it, one line says so.
- `run-events` -- without dlt, `job_status_changes`, every change of status of
  every job: rows are added and never changed, so each day whose rows differ from
  the lake's is replaced as a whole (`events.py`). The same for `job_counts`,
  CERN's counts by site and minute; `site_names` is taken over whole, but not when
  `landing`'s is empty: the lake keeps what it has. A table that
  fails is a line
  `EVENTS table=... FAILED`, the others are still tried, and the step ends red.
  It takes a lock of its own.
- `run-texts` -- `trace_text`, the text of each job's trace: `landing` keeps it
  packed, the lake has it plain (`texts.py`). Sliced and read by transaction as
  `run-nightly`'s tables, by a dlt pipeline of its own (`alice_ingest_texts`). A
  row that cannot be unpacked or has another MD5 is not loaded: a line
  `TEXT table=trace_text not_loaded=...` names the jobs, and the check shows them
  as missing. Its slices are bounded by bytes as well as rows, and end early
  where the texts are long. It takes a lock of its own.
- `run-sitesonar [--limit N]` -- CERN's measurements of the worker nodes into
  `site_sonar` (section 5e). It reads the files from `SITESONAR_SINCE` on that the
  lake lacks, the oldest first; `--limit N` stops after N of them that add rows.
- `run-retention` -- landing-row retention against `RETENTION_DAYS`, gated on
  the lake holding the same content (section 5b below).
- `check-freshness` -- is the data young, and is all of it there? Requires
  `TRINO_URI`. Exit 1 when something is stale or missing (section 5d):
  a table without a commit, or `job_info` or `trace` without a row, younger than
  `FRESHNESS_MAX_AGE_HOURS`; or `landing` has rows that the lake lacks. Exit 3
  when it could not ask (Trino or `landing` away), so nothing is known.
- `run-maintenance` -- weekly Iceberg snapshot expiry
  (`table.maintenance.expire_snapshots().older_than(...)` for every table
  currently registered under `alice`).
- `run-trino-maintenance` -- weekly Trino physical maintenance (Plan 3
  Task 3): `ALTER TABLE ... EXECUTE optimize` / `expire_snapshots` /
  `remove_orphan_files` per `alice.*` table -- the physical file-level GC
  pyiceberg 0.11.1's `run-maintenance` cannot do on its own (`maintenance.py`'s
  module docstring). Defers (exit 0, no-op) if `ingest-nightly` is currently
  Running, unless `MAINTENANCE_FORCE=1` (section 2's env-var table).
  Requires `TRINO_URI`.
- `apply-views` `[--strict]` -- idempotent `CREATE OR REPLACE VIEW` DDL
  restoring the ML consumer's dtypes-contract column spellings over the
  dlt-normalized `alice.*` tables, into schema `lake.contract` (Plan 3 Task
  2; `views.py`'s module docstring has the full view-storage-path evidence).
  `--strict` exits 2 instead of only warning when live `jdl__*` columns with
  no contract-mapping counterpart are found (drift detection -- Plan 4's
  cutover gate). Exits 2 and leaves the views alone when a column they need is
  missing, or holds only a part of the values because dlt put others into a type
  variant. `APPLY_VIEWS_ALLOW_UNSEEN=true` tolerates JDL fields that no job has
  had yet (`views.py`, "First use"). Requires `TRINO_URI`.

The scheduled `CronWorkflow`s (`envs/prod/orchestration/templates/ingest-cronworkflows.yaml`)
run `run-nightly`/`run-sitesonar`/`run-maintenance` on
`.Values.ingest.schedules.{nightly,sitesonar,maintenance}` (kind/default:
`02:00`, `23:30`, Sunday `12:00`: maintenance gives way to a running nightly, silently, and
waits another week). `ingest-nightly` is a 6-step DAG: `run-nightly` first; once it has
succeeded, `run-events` and `apply-views` beside each other; then `run-texts` once
`run-events` has ended, however it ended, and `run-retention` once `run-texts` has, however
it ended (after the texts, or it would hold an old job for a text that is an hour late; and
one after the other, they fit the node beside Trino); and `check-freshness` once both loads
have ended. A red step does not stop the others and turns the workflow red. A load that fails (`run-nightly`, `run-events`,
`run-texts`) is tried twice more, after 5 and 10 minutes, unless it was killed for memory;
all tries share the workflow's 6 hours. One try of `run-events` has 20 minutes, one of
`run-texts` an hour, each 6 GiB of memory. On the first night after the history or the texts are new, their
views appear a night later: the views do not wait for them.
The loads and retention prefer `avx2-0`, whose processor is twice as fast as a worker's.
**A load of everything** (a restored `landing`, a new major version of PostgreSQL) takes longer
than that deadline on a worker once 14 days are there: 15.3 million jobs took 3 h 38 min on
`avx2-0`, about 6 to 7.5 h on a worker (2026-12-26). The workflow then turns
red at its deadline and the next night goes on after the last slice: nothing to do. In a hurry,
start `run-nightly` by hand.
`ingest-maintenance` is a 2-step DAG: `run-maintenance` (pyiceberg) ->
`run-trino-maintenance` (Trino physical GC), same hard-dependency shape.

## 4. Watermark state location

dlt's `destination="filesystem"` persists BOTH the actual Iceberg data and
its OWN pipeline/schema bookkeeping as plain objects directly in the S3
bucket, **entirely outside the Iceberg catalog** -- Lakekeeper/pyiceberg
never see these objects; they are pure dlt-side state. Verified live twice:
first by the Plan 2 Task 5 reviewer (via a `boto3`-based probe against the
running kind cluster), and independently re-verified in this session (Task
6) by listing every object under the prefix with `fsspec`'s `s3`
filesystem from inside a throwaway pod using the pinned ingest image and
the live `ingest-env` Secret. Exact layout observed on kind, bucket
`warehouse`, key-prefix `lakekeeper-warehouse` (i.e. `S3_BUCKET=
warehouse/lakekeeper-warehouse`):

```
s3://warehouse/lakekeeper-warehouse/alice/
  _dlt_loads/            one <schema_name>__<load_id>.jsonl per pipeline.run() call
  _dlt_pipeline_state/   one <pipeline_name>__<load_id>__<schema_hash>.jsonl per run, of
                          `run-nightly`'s pipeline and of `run-texts`' --
                          THIS is the incremental watermark: the most recent file
                          holds, per table, the landing database's transaction id
                          (`landing_position`) from which the next run reads on
                          (`pipeline.py`'s module docstring), and how far a run
                          has come that is not through a table yet (`unfinished`).
                          Written only after a slice's load has completed
  _dlt_version/          schema-version bookkeeping, one file per schema change
  init                   marker object written on first pipeline init
  job_info/               } real Iceberg table dirs (data/ + metadata/),
  trace/                  } created/committed via the Lakekeeper REST catalog --
  trace_usage/            } these ARE visible to pyiceberg/Lakekeeper, unlike
  trace_text/             }
  mon_jdls_parsed/        } everything above this line
  job_status_changes/     } (written by pyiceberg alone, cut by day; no dlt state)
  job_counts/             }
  site_names/             } (one file, written anew every night)
  site_sonar/             } (written by pyiceberg alone, a commit a file; no dlt state)
  ...
```

**A deletion in `landing` never reaches the lake:** a run reads the rows written
since that transaction, and a row that is gone was not written. Whoever corrects
something there changes the row.

`pipeline_name` is `alice_ingest_nightly` for `run-nightly`'s four
resources (job_info/trace/trace_usage via `sql_database`, mon_jdls via `sql_table`
carries schema name `sql_database` in the `_dlt_loads`/`_dlt_version`
filenames -- both land under the same `alice_ingest_nightly` pipeline
state) and `alice_ingest_texts` for `run-texts`.

**This matters operationally**: dropping the Iceberg tables/namespace via
the catalog API (`purge_table`/`drop_namespace`) does **not** reset the
pipeline -- the next run restores the old schema/watermarks from this
leftover bucket-side state (found the hard way in Plan 2 Task 3; see
section 6, "Reset procedure").

## 5. Failure modes

### 5a. Schema-contract freeze violation

Every table is loaded with `schema_contract={"columns": "evolve", "data_type":
"freeze"}`: new **columns** may appear over time (dlt evolves the Iceberg
schema automatically), but an existing column's **type** is frozen -- a
type change is a hard failure, not a silent coercion.

What it looks like: `pipeline.run()` (inside `run-nightly`'s pod logs)
raises `dlt.common.schema.exceptions.DataValidationError` (or the DAG step
simply shows `Failed`/`Error` in `kubectl -n datalake-orchestration get workflow
...`), e.g. (real instance hit in Task 3):

```
DataValidationError: ... job_info.job_submit_timestamp frozen as
timestamp/timezone: True from the OLD schema, incoming bigint
```

What to do:

1. Check the pod logs (`kubectl -n datalake-orchestration logs <pod> -c main`) for
   the exact column + old-vs-new type.
2. Determine whether the SOURCE actually changed type (a real upstream
   schema change -- stop, this needs a design decision, do not paper over
   it) or whether Iceberg is frozen on a STALE type from a previous
   fixture/schema iteration that no longer matches the source (the Task 3
   case: a fixture bug, already fixed at the source).
3. If it's case 2 (stale frozen type, source is now correct and should
   define the schema going forward): **on kind**, run
   `hack/reset-pipeline.sh` (section 6) to wipe both the catalog tables/namespace
   AND the bucket-side dlt state, then rerun ingestion so dlt learns the type
   fresh. **Do not** just drop the Iceberg tables and rerun -- section 4 explains
   why that alone doesn't work. **In production nothing is wiped:** `backfill.md`,
   section 4.
4. If it's case 1 (real upstream type change), this needs a conscious
   migration decision (a new column? the table written again with the new
   type?) -- not a routine runbook action, escalate.

### 5b. Retention: `unverified > 0`

The rule (`retention.py`'s module docstring has the details): a job leaves the
landing database as a whole or not at all. Its `job_info`, `trace`, `mon_jdls`
`trace_usage` and `trace_text` rows are deleted together (a job need not have the last two), when the job has been quiet for `RETENTION_DAYS`, the
lake holds every one of them **with the values they have in PostgreSQL now**, and
none has changed since they were compared.

**When the texts hold everything back and `landing`'s disk fills.** A job leaves as a whole, so a `run-texts`
that fails night after night keeps every job whose text the lake lacks: `RETENTION table=trace_text` shows them
as unverified, and `landing` grows. Repair the step (its log; its memory and deadline in `values.yaml`). If the
disk does not wait, empty the table in `landing`:

**First give it a line in `docs/data/faults.yaml`:** the next check finds nothing lacking, and `days_ready` then
calls these days ready.

```sql
SET lock_timeout = '5s';
TRUNCATE trace_text;  -- the texts the lake does not have yet are lost for good
```

`TRUNCATE` waits for whoever is reading the table, and every later statement on it waits behind the `TRUNCATE`,
the fetcher's writes too: hence the timeout. When it runs out, try again.
A job need not have a row there, so the next `run-retention` lets the jobs go, with all else of theirs that the
lake holds. `trace_text_dictionary` stays.

`run-retention` exits non-zero when more than 100 old jobs are held back
(`retention.py`, `HELD_BACK_ALLOWED`), and on an abort (5c); it then raises
`WorkflowFailed`. A few stay held back without a red night, so look at the number
now and then. The summary lines, printed on every run:

```
RETENTION kept=<n> deleted=<n> unverified=<n>
RETENTION held_back=<jobs> allowed=100 job_ids=<the ten smallest>
```

with a `RETENTION table=<name> ...` line per table above it. `unverified` counts
jobs whose row in that table the lake does not hold as it is; `kept` counts all
rows left in place, including the other rows of those jobs. A warning lists up to
20 jobs per table with the reason: `not in the lake`, `differs in status`,
`implausible timestamp`, ... (column names only, never values). A job that gets
an event while retention runs is no longer old and is not counted.

After a crash or a failover PostgreSQL can have an older row than the lake, so
three differences are accepted, by the same rules by which the nightly writes
(`lake_status_stands` in `pipeline.py`):

- the lake has `DONE`: nothing the collector writes later replaces it, because it
  stops asking about a job once it is `DONE` (so a `DONE` job that a user
  resubmits after retention has removed its rows stays `DONE` in the lake);
- PostgreSQL has no status, submit time or flag (yet), and the lake has one;
- the lake has a later `last_update`; there it never goes back.

Between any other two statuses PostgreSQL's wins, so an `ERROR_*` or `KILLED` goes
back to an older status when a failover loses the update and a nightly had read
it in the fraction of a second before (replication lag on 2026-12-22: 0.24 s).

What to do:

1. Has the last `run-nightly` succeeded (`kubectl -n
   datalake-orchestration get workflow -l workflows.argoproj.io/cron-workflow=
   ingest-nightly`)? If not, that is the cause. Fix it; the rows wait.
2. If it has, the nightly missed these rows. It reads them again by itself once
   retention has refused them for two days. To repair
   them at once, run a nightly with `INGEST_REREAD_SINCE` (`backfill.md`); for
   `trace_text`, `run-texts`.
3. If they are still held back after that, nothing repairs them by itself. Either
   the lake cannot hold them as they are (a `trace` number outside
   `decimal(38, 10)`), or the trace has a timestamp that cannot be one (0, for
   example; it is never deleted), or ingest has a bug. Look at one job on both
   sides. **Such a job stays held back until somebody decides about it.** Up to
   100 of them do not turn the night red; the other jobs are still deleted. A job
   that the lake lacks altogether is still a red night: `check-freshness` finds it
   (5d).
4. **Never delete the held-back rows by hand.** They are the only correct copy.

A warning `older, different JDL, superseded by the last one` is not an error: the
collector had inserted two different JDLs for a job, the one written last is
served, and the older copy was deleted with the job.

### 5c. `RETENTION ABORT: implausible trace timestamps`

`trace.laststatuschangetimestamp` is epoch milliseconds. A value that does not
decode to a date between 2020 and 2035 cannot be one (0, -1, or a wrong unit).
One such row holds back its own job (5b). When there are many among the recent
jobs, at least 10 and 5% of their traces, the unit has most likely changed, and
`check_trace_plausibility()` stops the whole run **before any table's delete**:

```
RETENTION ABORT: implausible trace timestamps in N of M rows of recent jobs
(from ... to ...; expected epoch milliseconds between 2020-01-01 and 2035-01-01) -- refusing to
delete anything. ...
```

A change of unit reaches 5% within about a day. Until then the rows with the new
unit are held back one by one, so nothing is deleted on a wrong age.

Find out what changed at the source (the collector, or a fixture or migration
that writes seconds) and fix it there. Do not "fix" this by widening the window.

### 5d. `check-freshness`: stale, missing, or not asked

It prints what it found. `COMPLETENESS` compares `landing` with the lake for the
jobs that were quiet before the night began, and for traces and JDLs of jobs
quiet a day longer:

| In the line | Meaning |
|---|---|
| `jobs_missing`, `traces_missing`, `jdls_missing` | rows of `landing` that the lake does not have |
| `table=trace_usage rows_missing` | the same for `trace_usage`, which has a line of its own and is dated as traces are |
| `table=trace_text rows_missing` | the same for `trace_text`. Rows that cannot be unpacked stay missing: `run-texts`' `TEXT ... not_loaded` lines say why |
| `jobs_older_in_lake` | the lake has an earlier `last_update` of the job than `landing` |
| `first_missing_job`, `first_older_job`, ... | the smallest `job_id` of each thing found, to look at |

**In Trino `landing.public.trace_usage` has only `job_id`:** the connector leaves the lists out, without an error. So a
comparison of its contents with the lake cannot be made there; retention compares them, and the check asks for `job_id` only.

**A text that is refused stays refused:** its job is read again every night once it is overdue, the check stays red
and retention keeps the job, until the row in `landing` is written anew with a text that unpacks to its MD5. The
`TEXT table=trace_text not_loaded=...` lines of `run-texts` name the jobs and say why. To let one job go without
its text: `DELETE FROM trace_text WHERE job_id = <id>;` in `landing`; the check is green again and retention takes
the job. Many such rows (only a fault of the fetcher makes them) slow every night, as each is read again. A job let go
so gets a line in `docs/data/faults.yaml` first: its text is gone, and the check says nothing of it.

The usual cause of either is a lake that has gone back: a restored catalogue, or a
table rolled back to an earlier snapshot. The ingest reads on from where it was,
so no night repairs it by itself. Run a nightly with `INGEST_REREAD_SINCE` set to
before that moment (`backfill.md`, section 2; `run-texts` the same way for `trace_text`), then the check again. Retention
keeps what the lake lacks, so nothing is lost while `landing` has the rows.

**Rows that are there and say nothing** have a line of their own, printed every night:
`DESCRIPTIONS newest_ids=2000000 jdls=<n> unreadable=<n> empty=<n>`, with a few `job_id`s of each.
`unreadable`: the parser could not read the description (`jdl_parse_ok` not true). `empty`: it read it, and
found neither `jdl__ttl` nor `jdl__executable`, which every real one has had. Red above 1% of them and more
than 10 (a young lake has too few for a share to mean much). Only the newest job ids are asked: a fault
that begins tonight would not show among millions of good rows from before.

What to look at: `full_jdl_raw` in the lake has the whole text of one that cannot be read; `landing`'s
`full_jdl` has any of them for as long as the row is there (14 days). If the parser is at fault, mend it
(`jdl.py`) and read the rows again while `landing` has them (`INGEST_REREAD_SINCE`, `backfill.md`). If the
descriptions come like that from CERN, it is the collector's matter.

**Texts that are not a job's** have a line of their own: `TEXTS newest_ids=2000000 texts=<n> withheld=<n>
not_made=<n>`, with a few `job_id`s of each. The fetcher writes `text withheld: <kind>` instead of a text in which
its search still finds something after the mask, and `text not kept: could not be made` where it could not make
one. Red above 1% of the newest texts and more than 10, each of the two by itself, as for the descriptions. Both
are the collector's matter: a mask that no longer works, traces of a new shape, or a fault of the fetcher.

**The tables of events** (`job_status_changes`, `job_counts`): `EVENTS table=... days=<n> rows_landing=<n>
rows_lake=<n> days_lacking=<n>`. Every day of `landing` that is over, as far as it was written before the night
began, by its number of rows and, for the history, a sum over `seq` and `job_id`. `job_counts`, of which `landing`
drops nothing, only for the two days before the running one. Red when the lake has fewer rows of a day, or as many with another
sum. More rows in the lake is as it is after a failover of `landing` (they stay, by the load's rule): the day gets
a line of its own with `keys_lacking`, which is red when it is not 0. What is red the next night's load replaces;
if it stays, look for `EVENTS table=... FAILED` in the log of `run-nightly`, which does not turn red for it.
There are some days to act in: `landing` drops a day of the history 14 days after its end. An older day of
`job_counts` that lacks rows is not loaded again by itself.

`data=STALE` with a fresh commit: the nights go on, but nothing new arrives. Look
at the collector (`job_info`'s newest `last_update` in `landing`).

`COULD NOT BE MADE` (exit 3): Trino or `landing` did not answer, or `landing` has
no job old enough to compare. It says nothing about the lake.

**One red night after an outage of a collector, green the next: nothing to do.** It wrote
rows with an older `last_update` after the load had read, and the next load brings them.

### 5e. Site Sonar (`run-sitesonar`)

CERN makes a file a day at 21:59 UTC (`site-sonar-<epoch>.out.xz`, some 15 MB, 315 MB unpacked, a JSON line a host).
The step takes the fields named in `ingest/src/alice_ingest/sitesonar_fields.py` and nothing else: the environment
of a host can hold credentials and names of users. Do not paste lines of a file anywhere, and do not keep the files.
A column is `<test>__<field>`; a value that does not fit its type is NULL and counted. Beside CERN's `source_file` a
row has `loaded_at_ms`, when our load wrote it (`ml-extraction.md`, on what was known when). A text is one line of at most
256 signs (the long lists of flags: 4,096 in all, 256 a flag); `linger__lingering` is one of three words.

**What is taken from CERN is limited** (`sitesonar.py`): the files are fetched over HTTP, as over HTTPS the server's
certificate does not verify against the public roots, so a file's address is made from the directory's and the ten
digits of its name, and no redirect is followed. An answer has 10 minutes and 100 MB; a file 2 GB unpacked, 4 MB a line, 100,000 lines and 10,000 names that
the list does not know. A line whose `last_updated` is before 2020, or later than an hour after its file was made, is a
broken one.

What the log says, and nothing of a file's contents:

| Line | Meaning |
|---|---|
| `files_listed=... files_in_lake=... files_to_fetch=... files_skipped=...` | what there is to do, and what `SITESONAR_SKIP` leaves out |
| `file=<epoch> rows=... there_already=... lines_broken=... values_not_fitting=...` | one file, committed |
| `file=<epoch> values_not_fitting_in=<column>:<n>` | CERN sends another kind of value there: look at the type in the list |
| `file=<epoch> adds no row ...` | everything of it was there; it is read again every night and does not count against the limit |
| `unknown_tests=...`, `unknown_fields=...` | CERN sends something new: add it to the list, or to what is left out. A name is said only where 100 hosts of a file have it and it is at most 40 signs long; the others are only counted (`... not said`): such a name can be a line of a host's text |
| `file=<epoch> tests_not_objects=<test>:<n>` | the result of a test is no object at so many hosts: nothing of it is read there |
| `days_missing=<n> days=...` | days since `SITESONAR_SINCE` of which the lake has no file: CERN made none, or it is still to be read |
| `file=<epoch> NOT LOADED: <class> ...` | red, below |

**No new file is no failure.** The step is green and `days_missing` grows; the check of the nightly asks nothing
about this table's age. A file that appears later is read the next night.

**Red** when the list of files cannot be had or names none, or a file cannot be fetched or unpacked (tried twice), is
over one of the limits above, or has no row that can be read (an empty one, too). The other files are read all the same,
and the next run tries the one that failed again.
A measurement that it had gets the `source_file` of the next file that has it: from the broken one nobody could have
known it. **A file that stays broken at CERN** keeps the step red until it is left out: put its epoch into
`ingest.sitesonarSkip` (`SITESONAR_SKIP`), in quotes, beside those that are there. It is then said in the line of files
and counted (`files_skipped`), and its day is still named as missing unless another file is of that day.

**Its image** is its own (`images.ingestSitesonar`), so that the nightly's can stay as it is: after a change under
`ingest/` that Site Sonar needs, wait for the workflow "ingest-image" on `main`, put its digest there, and merge. The
chart takes only a digest of our image, and on the pull request `lint` fails unless the commit it was built from has the
list. **Never pin an image from before `sitesonar_fields.py`:** its import keeps every field of a file. To try a change
before that, `hack/try-ingest.sh -e SITESONAR_LIMIT=1 run-sitesonar` runs your checkout's code, and writes into the
real lake.

**`lake.contract.days_ready` reads `source_file`** (`docs/data/days_ready.sql`): a day is ready when a row's file is of
that day, which holds as long as a file goes in as one commit.

**To stop it**, set `ingest.sitesonarSuspended: true`; what it has not loaded it reads when it runs again.

## 6. Reset procedure (kind only)

`hack/reset-pipeline.sh` -- wipes the `alice` Iceberg namespace/tables AND
the underlying S3 bucket-side dlt state (section 4) in one step. **It refuses
every context but `kind-datalake-v2`, and no flag says otherwise:** from 6 January
2027 retention deletes old jobs from the landing database, and the production
lake has the only copy of them (`job_status_changes` older than 14 days it has
already: `landing` drops those days by itself). Does **not** touch the landing PostgreSQL
tables -- reset those separately (on kind, rerun `hack/seed-fixture.sh`,
which `TRUNCATE`s and re-seeds deterministically; note its `CREATE TABLE IF
NOT EXISTS` does not migrate an existing table's columns, so drop the PG
tables first if the fixture's schema itself changed).

```bash
hack/reset-pipeline.sh --yes
```

Idempotent and safe to rerun: reports `0 table(s)` / `namespace ... already
absent` / `0 object(s)` if there's nothing left to wipe.

`hack/lake-protect.sh` shows which tables are protected and, with `--yes`, has the catalog refuse to drop the four that
are never to be wiped, or to register over one (so before `hack/lake-restore.sh table`: `--off <table> --yes`, and protect
it again after). Protection stops no `DELETE`, no `CREATE OR REPLACE TABLE`, no rename, and not this reset, which deletes
with `force`.

## 7. Idempotency guarantees

**`job_info`, `trace`, `mon_jdls_parsed`, `trace_usage` and `trace_text`** use
`write_disposition={"disposition": "merge", "strategy": "upsert"}` on
`primary_key="job_id"`: one row per job, whatever is read twice replaces itself.
A run that fails or is killed leaves the watermark where it was; the next one
goes on after the last slice that was loaded, and then reads what has been
written since. A nightly reads only rows written since the last
successful one, plus a safety margin of a million transactions (about half an
hour of collector traffic; `pipeline.py`, `XID_SAFETY_MARGIN`). Rows in that
margin are rewritten, so on a small database, such as kind's, every run commits
new snapshots.

Several JDL rows of one job (the landing table has no key, and a restarted
collector inserts a JDL twice) become one row in the lake: the one written last,
by `mon_jdls.seq`. That column is ours, added by the fetcher's first step before it
starts (and by MLClient's, where it runs: `mlclient.md`); without it `run-nightly` and
`run-retention` refuse to start.

Only one nightly or retention runs at a time, also when one is started by hand:
a second one exits at once with `another nightly or retention is running`. `run-events` and
`run-texts` each have a lock of their own.

**`site_sonar`** has one row a measurement, (`host_id`, `last_updated`). A file has each host's newest result of the
last seven days, so most of it differs from the file before and some of it does not: only rows whose key the lake lacks
are written, each file in one commit. A run that is killed, a second run and a file read again all add nothing twice.
Which files the lake has it says itself (`source_file`); there is no state beside the data.

**When a row reached the lake:** every row of `job_info`, `trace`, `trace_usage`, `trace_text` and `mon_jdls_parsed`
has `_dlt_load_id`, the id of the load that wrote the row **as it stands now, not the first one**: the time that
load began, in seconds since 1970 (in Trino `from_unixtime(CAST(_dlt_load_id AS double))`). It is NULL in the rows
of the first four that were written before the column came (31 December 2026). Their contract views leave it out;
that of the descriptions serves it, as before. A file from before the column is read whole by pyiceberg, not by
parts (`lake.batches_of`), until it is rewritten: of `trace_text`, whose files can be large, that costs memory
once for each (774 MB for 400 MB of long texts, 2026-12-28).

## 8. Time, size, and how both grow

Measured 2026-12-22 on local disk with synthetic rows of production's size, one
busy CPU, and the row counts below in PostgreSQL. S3 is an estimate from its
measured latency (60 ms for a small write, 7 to 28 ms for a small read, 30 MB/s
up and 113 MB/s down for one stream). **Check it against the first real nights.**

| | Work | A night today | Five times gen-1 |
|---|---|---|---|
| Rows (`job_info` changed / JDLs / traces) | | 1.2 M / 520,000 / 520,000 | 4.2 M / 1.35 M / 1.3 M |
| `job_info` | 45 to 75 s per million rows | 1.5 min | 5 min |
| `trace` | 60 s per million | 0.5 min | 1.5 min |
| JDLs | 1.1 ms each, two thirds of it parsing | 10 min | 25 min |
| Requests to S3 | about 1 s per slice | 16 slices, 0.3 min | 39 slices, 0.7 min |
| Bytes to and from S3 | up to 300 MB / 800 MB | 0.2 min | 0.5 min |
| **`run-nightly`** | | **about 13 min** | **about 33 min** |
| **`run-retention`** | 1.1 ms per job with a JDL, 0.13 ms per job without | **about 10 min** | **about 29 min** |

`trace_usage` came later (2026-12-27) and is in none of these figures. Made-up
rows suggest 0.36 ms more of retention for each job that has one, to read the
lists and compare them; its load has not been timed.

`trace_text` has a step of its own (`run-texts`) and is in none of them either.
Made-up texts, all in one partition, a VM's local disk (2026-12-28); time and
peak memory of the whole process:

| | 200,000 texts of 7 KB | 100,000 texts of 100 KB |
|---|---|---|
| first load | 80 s, 1.5 GiB | 330 s, 1.9 GiB |
| 500 of them written again, the partition in one file | 24 s, 0.8 GiB | 52 s, 1.1 GiB |
| `run-retention` over all these jobs: reading their texts from the lake, and its peak | 15 s, 0.6 GiB | 41 s, 0.6 GiB |

A file of texts is read 64 rows at a time and written anew in parts (`lake.py`,
`READ_BY_PARTS`), so the memory goes with the slice and not with what the lake
holds. What Trino's `optimize` writes was read so, too: 1.2 GB of texts in one
file took 390 MB, against 3.2 GB when read whole (real Trino, 12,000 made-up texts).

A slice makes 5 or 6 small writes one after the other (manifest list, one or two
manifests, `metadata.json` written by Lakekeeper, dlt's state and load record),
about 20 small reads and HEAD requests, and five calls to Lakekeeper.

**What grows with what**

- With the night's rows, in a straight line: everything in the table above.
- With the 14 days in PostgreSQL: two or three passes over each table to find the
  changed rows, 5 to 15 s per 10 million rows. And the first slice of JDLs: it has no
  lower bound and walks through all JDLs and jobs, 2 to 5 minutes with 3.8 million JDLs
  and 48 million jobs in PostgreSQL (2026-12-23).
- With the size of the lake: next to nothing for rows that are new. A slice that
  replaces rows opens the list of all files, 2.5 ms per file of the table: one
  second more per JDL slice after two years at today's rate.
- Memory: with the slice, and with the fullest partition of JDLs. Partitions that Trino
  has compacted need more than the 2.9 GB measured on the ingest's own files. Measured
  2026-12-23 with 500,000 JDLs of 3.9 KB in each (the width until 2026-12-25; now 200,000): 3.7 GiB for a slice that replaces rows in
  one of them, 5.9 for one spread over seven, 5.0 in a whole nightly, 2.1 for retention.
  The last slice has no upper bound: everything that arrives during the night is in it.
  It doubles if JDLs become twice as long.

**Objects in the bucket** (Cyfronet recommends at most 50,000). After the weekly
maintenance there is one file per partition:

| | Today | Five times gen-1 |
|---|---|---|
| data files per year, compacted (about 6 to 60 MB each) | 2,700 | 9,600 |
| ... and of `trace_usage` (about 100 MB each) | 900 | 3,200 |
| ... and of `trace_text` (about 120 MB each) | 2,250 | 8,000 |
| ... and of `job_status_changes` (about 3 a day, never compacted) | 1,100 | 4,000 |
| ... and of `job_counts` (1 a day) | 370 | 370 |
| data files waiting for compaction and expiry (three weeks of nights) | 1,500 | 4,700 |
| manifests, manifest lists, `metadata.json` (three weeks) | 1,400 | 3,300 |
| dlt's records (30 days) and state (at most 100 files a pipeline) | 1,000 | 2,200 |

So about 11,000 objects after a year today, and 35,000 at five times gen-1. This
depends on `ingest-maintenance`: without it, five times gen-1 passes 50,000
within the first half year.

**What to turn when the volume grows**

1. Three times gen-1: nothing. Watch the two durations and the pods' memory.
2. Five times: still one pod and one process. If the night has to be shorter, the
   two CPU-bound parts can be divided, because slices of a table and batches of
   retention do not depend on each other: parse the JDLs in a process pool
   (dlt's `table_loader_class`), and give each retention process its own range of
   the old job_ids. Neither is built.
3. `PARTITION_WIDTH` (`lake.py`) if there are too many files, or too much memory
   is needed. It takes effect when a table is created. For one that exists (a
   `mon_jdls_parsed` from before 2026-12-25 still has 500,000):
   `ALTER TABLE lake.alice.mon_jdls_parsed SET PROPERTIES partitioning =
   ARRAY['truncate(job_id, 200000)']`, and keep the constant the same. Files of
   both kinds work side by side (`test_lake.py`); the next `optimize` rewrites
   all of them, once.

**The weekly `optimize` goes in portions.** Trino's memory goes with the
partitions a statement writes at once (28 to 45 MB each) and the rewritten files
it reads (about 75 MB each), not with the rows: 10 partitions of
`mon_jdls_parsed` took 0.8 to 1.1 GB, 40 took 1.6, 81 failed at 2.4
(2026-12-26). So each statement covers 2,000,000 `job_id`s on a fixed grid
(`maintenance.py`, `OPTIMIZE_STRETCH`): 10 partitions of descriptions, 4 of
`trace_usage`, one of `job_info` or `trace`. A stretch with nothing to join gets none, and the log has
a line for each statement. One that fails is named in the last line, leaves
nothing in the bucket, and the others go on. A run that is killed goes on the
next week: a joined partition has one file and is left alone.

A table from before the partitions keeps working, slowly: on kind, reset the
pipeline (section 6).

## 9. The logbook: what each step did

Every step of the pipeline, and every try of it, has a row in `landing.pipeline_runs` (`runs.py`): opened when
it starts, closed when it ends. **A row whose `ended_at` is NULL is a step that is at work, or was killed.** The
step itself never depends on it: both writes are best effort and hold it up by 9 s at the most, and without the
table or the right to make it the log says so once. The lake has the table as `lake.alice.pipeline_runs`, as far
as the last load of the history (`run-events`); a load or a check of it that fails turns nothing red.

| Column | |
|---|---|
| `pod`, `started_at` | the key: one row a try |
| `run`, `step` | the workflow (without one, the pod) and the command; the tries of a step of a run share both |
| `scheduled` | one of our CronWorkflows started it (`ingest-...-<seconds>`); false for a run by hand |
| `image` | which code ran |
| `ended_at`, `outcome`, `exit_code` | `ok` or `failed` |
| `error` | the class of the exception, never its text |
| `numbers` | `{table: {name: number}}`; the table `""` is the step as a whole |
| `trace_id` | the step's trace, where tracing is on |

The last scheduled night, step by step:

```sql
SELECT step, outcome, exit_code, error, started_at, round(extract(epoch FROM ended_at - started_at)) AS seconds
FROM pipeline_runs
WHERE run = (SELECT run FROM pipeline_runs WHERE step = 'run-nightly' AND scheduled ORDER BY started_at DESC LIMIT 1)
ORDER BY started_at;
```

What the last loads wrote, table by table (why did a night take longer: rows new and rows read again):

```sql
SELECT started_at, t.key AS "table", t.value ->> 'rows' AS rows, t.value ->> 'there_already' AS there_already,
       t.value ->> 'bytes_written' AS bytes_written, t.value ->> 'bytes_replaced' AS bytes_replaced
FROM pipeline_runs, jsonb_each(numbers) AS t
WHERE step = 'run-nightly' AND t.value ? 'rows'
ORDER BY started_at DESC, t.key LIMIT 30;
```

**A load by hand that exits at once because another is running is the newest row of its step, and hides the one
at work** in the metrics (and in any query for "the newest"): look for the open row.

Steps that never ended:

```sql
SELECT run, step, pod, started_at FROM pipeline_runs WHERE ended_at IS NULL ORDER BY started_at DESC LIMIT 10;
```

The numbers (`runs.NAMES` is the whole list; another name is never written). `lake.contract.days_ready` reads some
of the check's (`docs/data/days_ready.sql`): a name that changes has to change there too, and the view be made again.

| Of | Names (**added up** over the tries of a run; *states*, of which the last counts, in italics) |
|---|---|
| what a load wrote | `rows`, `there_already` (rows that took the place of one of the same job), `files_written`, `bytes_written`, `files_replaced`, `bytes_replaced`, `slices` |
| how a load went | `resumed` (passes that went on where a killed run stopped), *`caught_up`* (read by time again, after a failover), *`xids_since_last_load`*, `done_kept`, `unparsed` (descriptions), `not_loaded` (texts) |
| the history | `rows`, `kept_from_lake`, `days_replaced`, *`days_in_landing`*, `failed` |
| retention | *`old_jobs`*, `kept`, `deleted`, `unverified`, *`held_back`*, `superseded`, `changed_meanwhile`, `aborted` |
| the check | *`asked`*, *`missing`*, *`older_in_lake`*, *`committed_age_seconds`*, *`newest_row_age_seconds`*, *`judged`*, *`unreadable`*, *`empty`*, *`withheld`*, *`not_made`*, *`rows_landing`*, *`rows_lake`*, *`days_lacking`*, *`lake_rows`*, *`lake_files`*, *`lake_bytes`*, *`lake_snapshots`* |
| the check, against CERN | *`done`* (jobs DONE on the last whole day), *`done_masters`*, *`done_without_a_row`* |
| the check, of the traces read that day | *`traces`*, *`without_usage`*, *`usage_without_lines`*, *`without_text`* |
| maintenance | *`lake_rows_before`*, *`lake_files_before`*, *`lake_bytes_before`*, *`lake_snapshots_before`*, `snapshots_expired` |
| Site Sonar | `files`, `rows`, `there_already`, `lines_broken`, `values_not_fitting`, *`fields_unknown`*, *`days_missing`*, *`files_skipped`* |
| the views | *`views`* (applied), *`unmapped`* (lake columns no view serves), *`unseen`* (contract fields and columns beside them that no job has had) |
| columns | *`columns`*, *`columns_always_full`*, *`columns_no_longer_full`* |

Retention counts under `landing`'s names (`mon_jdls`); a load and the check under the lake's (`mon_jdls_parsed`).

**Against CERN** (`CERN day=... done=... done_masters=... done_without_a_row=...`): of the jobs the history says
ended DONE that day, how many have no row in the lake's `job_info`: masters, which have none, and the others, which
should be 0. Jobs that ended otherwise (`ERROR_*`, `KILLED`) are not counted. It and the sizes (`SIZE table=...`)
are counted after all that the check judges, and never turn a night red.

**Does every trace have its companions** (`COMPANIONS day=... traces=... without_usage=... usage_without_lines=...
without_text=...`): of the traces read on that day (`job_info.trace_read_at`, UTC) that are in the lake's `trace`,
those without a row in `trace_usage`, those whose row there has no line (of those with a row, in percent: the job's
agent never watched it), and those without a row in `trace_text`. The fetcher counts the same in `landing`
(cern-jobs-collector, `scripts/sql`). `trace_read_at` moves also where a trace was only confirmed and its row left
alone, and then nothing is written beside it: a trace from before its companion (`trace_usage`: 27 December 2026,
`trace_text`: 29 December, 08:52 UTC) that is only confirmed counts as without one, and is no loss. So the first
whole day for the texts is 30 December. A text that `run-texts` refused (`not_loaded`) is in `without_text` too: that
one is a loss, and the check is red for it by itself. These numbers never turn it red.

**Is a column still full** (`fill.py`, `COLUMNS table=... columns=... always_full=... no_longer=<names, with their
share now>`): of `job_info`, `trace`, `trace_usage` and `mon_jdls_parsed`, from Iceberg's counts of the empty values
of each file. Most columns come and go with the kind of jobs, so only those are judged that were at least 99% there
in each of the last 20 partitions of 50,000 rows and more (at least five) before the newest 4,000,000 job ids.
`no_longer` names those that are not in the newest (two partitions of `job_info`, twenty of `mon_jdls_parsed`, which
makes 4 to 5 a day); a break that lasts is named for some five days of jobs, and after that is part of what was
before: a field renamed at CERN, a parser that misses it, a collector that no longer writes it.
Not red; to be decided after two weeks of nights. The counts stay in the lake's metadata, so any past night can be
asked about again.

## 10. The trace of a step: where its time goes

With `ingest.tracesUrl` set (production), each step sends spans to the cluster's collector (`tracing.py`), under
the span Argo made for the step, so they are in Tempo inside the workflow's own trace. Traces are kept 72 hours;
what has to last is in the logbook (section 9).

**Finding a load's trace:** the step's row has its id from the start, a killed step's too:

```sql
SELECT run, step, started_at, trace_id FROM pipeline_runs WHERE step = 'run-nightly' ORDER BY started_at DESC LIMIT 5;
```

In Grafana: Explore, the Tempo data source, paste the `trace_id`. All runs of the pipeline: the search
`{resource.service.name = "alice-ingest"}`.

**The same id elsewhere**, so that each can be found from the other. While a step has a trace:

- **its log:** each line ends with `trace_id=<32 hex> span_id=<16 hex>`, the names OpenTelemetry has for logs that
  are not OTLP (https://opentelemetry.io/docs/specs/otel/compatibility/logging_trace_context/), each row of a
  traceback too. Python prints the traceback of a step that failed after the trace has ended, so that one has none;
  the line before it, `TRACE step failed: <class>`, has them. In Loki, search for the id.
- **Lakekeeper's lines** about the step's requests: `request_id` is the trace's id, sent as `x-request-id`
  (https://docs.lakekeeper.io/docs/nightly/logging/).

  Under Argo the trace is the workflow's, so all steps of a night have one trace id: their lines differ in
  `span_id`, their connections in the step's name, and Lakekeeper's lines about them only in their time.
- **PostgreSQL:** `application_name` of the step's connections to `landing` is `alice-ingest/<step>:<trace id>`, in
  `pg_stat_activity` and in the server's log records. Without a trace the address is left as it is. Only its query is
  touched, and a long step's name is cut so that the id stays whole. CNPG's metric `cnpg_backends_total` has the name as a label, so each step makes
  series of its own: some hundreds in the 30 days Prometheus keeps.

Without a trace the lines and the requests are as before.

What is in it:

    run-nightly                          the step: cicd.pipeline.name/run.id/task.name/task.run.result, process.exit.code
      restore                            the state and schema of the last load, taken back from the lake
      job_info                           one span a table
        slice                            alice.load.rows/replaced/bytes, alice.load.first_job_id/last_job_id
          build                          dlt looks the landing table up
          prepare                        what dlt's `run` does before it extracts
          extract                        alice.load.find_seconds, .read_seconds, .parse_seconds, .lake_seconds, .rest_seconds
            find, SELECT job_info, read lake    (read lake: job_info only, what the lake has of the jobs read)
          normalize
          load                           alice.load.rest_seconds (dlt's own work beside what follows)
            read old files, write files, commit
      trace, mon_jdls_parsed, trace_usage > slice > the same
      remove old load records
    run-events
      job_status_changes, job_counts, pipeline_runs
        SELECT <table>, compare days     what `landing` has of each day, and the lake's beside it
        day                              alice.load.day, alice.load.rows
          SELECT <table>, read old files, write files, commit
      site_names                         SELECT site_names, read lake, write files
    run-texts
      trace_text > slice > the same; `extract` has alice.load.read_seconds and .unpack_seconds
    run-retention
      find old jobs, SELECT <table>, read lake, compare, delete      one span a phase of the pass, added up;
                                                             reading and comparing, one a table
    check-freshness
      freshness, completeness, descriptions, texts, history, cern, companions, columns, sizes      one span a section,
                                                                                                and one a question
                                                                                                to Trino

The weekly maintenance has a span a table (`expire snapshots`; in Trino `optimize`, `expire_snapshots`,
`remove_orphan_files`). A span with `alice.load.added_up` stands for several stretches of time: its length is right,
where it lies is not. **A span that failed is marked so**, also where the step goes on: status error and `error.type`,
which is the class of the exception, `_OTHER` for a step of dlt's, `exit N` on a step that ended red without one; never
a text. A span with `alice.load.added_up` is made after its work and never says that it failed: the spans around it do.
Where PostgreSQL refused a span that was open meanwhile, its code is `db.response.status_code`.

**The names** are OpenTelemetry's where a convention has one, else ours under `alice.load.`; `db.collection.name` is
the table, also where it is the lake's. All of them: `tracing.NAMES`. On each span's resource: `service.namespace`,
`service.version` (the image's digest; `+<commit>` for a trial), `service.instance.id` (namespace, pod, container) and
`deployment.environment.name`.

**The slices that may have carried a job**, in Tempo's search (a slice's numbers are its lowest and highest: it
carried rows of jobs in that range, not surely of this one):

    { span.alice.load.first_job_id <= 3000000000 && span.alice.load.last_job_id >= 3000000000 }

**Whom a span talks to**, for the edges of the [service graph](https://grafana.com/docs/tempo/latest/metrics-from-traces/service_graphs/):
such a span is of kind CLIENT, names the other in `peer.service` and `server.service.name`, one of five, and says
where it is (`server.address`, `server.port`, from the settings):

| `peer.service` | spans |
|---|---|
| `landing` | `find`, `build`, `find old jobs`, `delete`, `SELECT <table>`; with `db.system.name`, `db.namespace` (`mon_data\|public`), `db.operation.name` |
| `lakekeeper` | `commit` (the manifests go to S3 first), `expire snapshots` |
| `cyfronet-s3` | `read old files`, `write files`, `read lake`, `compare days`, `restore`, `remove old load records`; with `aws.s3.bucket` (the bucket's name, without the prefix in it) |
| `cern-alimonitor` | `list files`, `fetch file` (Site Sonar); `server.address` only where `SITESONAR_URL` is set |
| `trino` | one a question: `SELECT`, `SHOW`, `ALTER`, `CREATE`..., with `trino.query_id` |

Most of them add up many calls, so **an edge's count and time are of phases, not of requests**. A question to Trino
is as long as we wait for it, and we look once a second (`TrinoClient.run`).

**What Trino did for a question is a trace of its own,** found by the number that both have: `trino.query_id` on our
span, then in Tempo `{ .trino.query_id = "<number>" }`. Until 1 January 2027 Trino's spans stood under ours. The trace of
a load was 8,637 spans long then, 7,830 of them Trino's, no browser drew it, and Tempo ran out of memory over it.

`extract` reads and parses. Where the rows come in one piece (the tables connectorx reads, and the texts), their
reading is a span of its own, `SELECT <table>`, with `db.response.returned_rows`, and `alice.load.read_seconds` of
the `extract`. The descriptions come in pieces between being parsed, so they have neither: what their reading takes is
in `alice.load.rest_seconds`. The texts' span is round the reading itself; a failed read of a table that connectorx
reads leaves no such span, only the `extract` that failed (`_OTHER`). What `job_info` asks the lake is
`alice.load.lake_seconds`, and is there only where the lake has something to be asked.

A question to Trino about a table that may not be there (yet), and is not, is no failed span.

A collector that is away, slow or refusing costs a step 5 s at the most at its end and one line in its log
(`TRACE ... spans not sent`); `spans` and `spans_not_sent` are numbers of the step. A switch: `ingest.tracesUrl: ""`.

No contents: only the attributes of `tracing.ATTRIBUTES` (a test plants a user's name in every text field and
looks for it in every span).
