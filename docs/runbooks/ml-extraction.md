# Runbook: ML bulk-extraction (`tools/extract_training_data.py`)

How to pull the datalake's tables out as
Parquet for offline ML training -- the replacement for
`alice_data_downloader.py`, the ML consumer's current script (Apache Arrow
Flight through Dremio, `job_id`-percentile shard/bisection retries,
hardcoded admin credentials in the script itself; see the redesign repo's
`research/2026-07-12_ml-consumer-data-contract.md` for the full picture of
what it does and why it's flaky). No Dremio, no Flight, no bisection, no
credentials baked into a script -- one DuckDB `COPY` per table against
Lakekeeper's Iceberg REST catalog.

## The tables

All of them are taken the same way; an example for each is in section 11. `job_id` joins them.

| table (`lake.alice.`) | one row is | good for | taken by default |
|---|---|---|---|
| `job_info` | a job: status, site, time of its last event | which jobs there are and how they ended: labels, and the key the others are picked by | yes |
| `trace` | a job: what its last run used | what a model is to predict: elapsed time, CPU time, memory | yes |
| `mon_jdls_parsed` | a job: its description (JDL), a column a field | what is known before a job runs: the features | yes |
| `trace_usage` | a job: lists of CPU, memory and disk over its last run (section 8) | how use changes while a job runs; the peak | yes, once the lake has it |
| `job_status_changes` | a change of a job's status (section 10) | waiting times, failures and repeated attempts, jobs that never ran | no |
| `job_counts` | a site in a minute: CERN's count of jobs running and waiting | how busy a site was | no |
| `site_names` | a name that a trace gives a site, and the site | joining `job_counts` with `trace` | no |
| `site_sonar` | a test of a worker node (`hostname`, `last_updated`) | what hardware a job ran on. **Not collected at present** | no |

## 1. Quickstart (PhD-student persona)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install duckdb==2.0.1          # only dependency -- no pandas, no pyarrow; without AVX2: 1.5.6 (tools/README.md)
```

```bash
python tools/extract_training_data.py \
  --output-dir ./training-data \
  --catalog-uri http://<lakekeeper-host>:8181/catalog \
  --token <bearer-token> \
  --warehouse default
```

Produces, in `./training-data/`:

- a Parquet file for each table with one row a job: `job_info.parquet`, `trace.parquet`,
  `mon_jdls_parsed.parquet` and, where the lake has it, `trace_usage.parquet`
- `manifest.json` -- row counts, Iceberg snapshot IDs, extraction
  timestamp (see section 5)

`--tables` takes other tables, or `all`. What is not taken is named at the end, with its number of rows. Every other
flag has a sane default except `--catalog-uri` and `--token`, which are deployment-specific and always required.

### Which jobs

Without the two options every row of every table is taken. `--from-day` and `--to-day` (UTC, both included) and
`--job-ids FIRST:LAST` pick jobs, and **the same jobs are then taken from every table**:

```bash
python tools/extract_training_data.py ... --from-day 2027-01-03 --to-day 2027-01-09
python tools/extract_training_data.py ... --job-ids 3100000000:3100999999 --tables all
```

- A job's day is that of `job_info.last_update`, its last event: for a job that has ended, about when it ended. A job that
  is still at work moves to a later day with its next event.
- The jobs are `job_info`'s. Those that only the history knows (still waiting, master jobs) come only without a selection.
- `job_counts` has no jobs and goes by the days of its own times; `site_names` and `site_sonar` are taken whole.
- The smallest and largest `job_id` of the jobs picked are in each table's query. How many files DuckDB skips by them
  has not been measured.

## 2. Where it can run today

**Only inside the cluster, or through `kubectl port-forward` (section 3).** The production
lake exists since 2026-12-22, but nothing leads to it from outside: Trino and Lakekeeper
have no route, and their network policies admit only our own pods. Lakekeeper runs without
authentication, so it cannot simply be given a route either: whoever reaches it can delete.
How students on the HPC cluster are to read the lake is an open decision (a login in front of
Trino and Lakekeeper, or a nightly export as Parquet into a bucket with a read-only key).
The Slurm example below needs a catalogue address that does not exist yet.

- The `--s3-endpoint`/`--s3-access-key`/`--s3-secret-key` flags (section 3)
  switch the script to an S3 key of its own. On kind that is a workaround for
  names that only resolve inside the cluster. **In production they are required:**
  Cyfronet's S3 is set up without STS, so Lakekeeper has no credentials to hand
  out (`docs/runbooks/bootstrap-cyfronet.md` §8), and `--s3-region` is
  `us-east-1`. Every consumer then holds a long-lived key; give out a read-only
  one, if Cyfronet offers those, before giving out any.

Run against the production lake from a pod on 2026-12-22, with static keys: all three
tables (324,750 jobs, 81,141 traces) in ten seconds, the counts equal to Trino's.

## 3. Running against kind (dev / this repo's acceptance proof)

Port-forward both Lakekeeper and MinIO from outside the cluster (two
separate terminals, or background them):

```bash
kubectl -n lakekeeper port-forward svc/lakekeeper 18181:8181 &
kubectl -n minio port-forward svc/minio 19000:9000 &
```

Fetch the MinIO root credentials this kind cluster's `ingest-env` Secret
also uses (see `hack/kind-up.sh`):

```bash
S3_ACCESS_KEY=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootUser}' | base64 -d)
S3_SECRET_KEY=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootPassword}' | base64 -d)
```

Run the extraction:

```bash
python tools/extract_training_data.py \
  --output-dir ./training-data \
  --catalog-uri http://127.0.0.1:18181/catalog \
  --token dummy \
  --warehouse default \
  --s3-endpoint http://127.0.0.1:19000 \
  --s3-access-key "$S3_ACCESS_KEY" \
  --s3-secret-key "$S3_SECRET_KEY" \
  --s3-region local-01
```

`--token dummy`: this kind cluster's Lakekeeper accepts any non-empty
Bearer token ("Bearer-anything" -- no real OAuth2 configured). A real
deployment needs a real Bearer token issued by whatever's guarding
Lakekeeper.

### Why `--s3-endpoint` is needed here (verified live, 2026-07-13)

Without it, DuckDB uses Lakekeeper's vended per-table storage credentials
by default (`ACCESS_DELEGATION_MODE 'vended_credentials'`) -- and those
credentials carry the **Kubernetes-internal** MinIO endpoint
(`http://minio.minio.svc:9000/`), which is not reachable from outside the
cluster even with the catalog itself port-forwarded. Verified: without the
override, extraction fails with
`IOException: Could not resolve hostname error for HTTP GET to
'http://minio.minio.svc:9000/warehouse/...'`. Passing `--s3-endpoint`
switches the script to `ACCESS_DELEGATION_MODE 'none'` and a manually
configured S3 secret pointed at the port-forwarded address instead -- see
`tools/extract_training_data.py`'s module docstring for the full discovery
trail (every DuckDB Iceberg-REST-catalog ATTACH option was checked; there
is no "keep vended credentials, just override the endpoint" option --
disabling delegation and supplying your own S3 secret is the only working
combination).

### Known gap: contract column spellings are not yet served (verified live, 2026-07-13)

The design keeps `alice-ingest apply-views` publishing ML-consumer
dtypes-contract column spellings (`LPMPassName`, `TTL`, `Packages`, ...) as
Iceberg REST-catalog **views** under `lake.contract.*` (see
`ingest/src/alice_ingest/views.py`). This script tries that schema first
for every table -- but as of duckdb 1.5.4 / duckdb-iceberg 75726455,
**DuckDB's Iceberg REST-catalog client cannot read Iceberg views at all**
(only tables; no view-read support is documented or was observed). This is
not "the views are missing" -- Trino reads them fine
(`hack/kind-verify.sh`'s Trino probes), and `SHOW SCHEMAS FROM lake` /
`duckdb_schemas()` list `contract` right alongside `alice` -- it's a client
capability gap in DuckDB's own Iceberg extension.

With DuckDB 2.0.1 (2026-12-23) the reason is another one: it reads views, but only
those that carry SQL in its own dialect (`Cannot query Iceberg view "job_info": no SQL
representation with dialect 'duckdb'`), and ours are written by Trino, in Trino's. The
fallback works as before; the script's warning still names the old reason.

**Practical effect today: every extraction falls back to `lake.alice.*`,**
the raw dlt-normalized column names (`jdl__lpm_pass_name` instead of
`LPMPassName`, `jdl__packages` instead of `Packages`, etc.), with a
`WARNING` printed per table and recorded in `manifest.json`'s
`fallback_reason` field. If your downstream loader expects the exact
dtypes-contract spellings, you currently need to rename columns yourself
after extraction (or wait for DuckDB to add Iceberg view support, at which
point this script picks up the contract spellings automatically -- the
fallback logic is generic "try, catch, fall back", not a special case, so
no script change will be needed when that happens).

**`fallback_reason` is disambiguated at runtime, not hardcoded (P3T4
review Important 1).** DuckDB raises the exact same `CatalogException`
whether the contract view genuinely exists server-side (the case above) or
the view was never created at all (e.g. `alice-ingest apply-views` was
never run after `kind-up` -- an ops mistake, not a client limitation) --
those two situations look identical from DuckDB's side but need very
different responses. Whenever the contract read fails and the `alice`
fallback is usable, `resolve_source()` issues a direct REST call against
the Iceberg REST catalog (`GET <catalog-uri>/v1/config?warehouse=<warehouse>`
to resolve Lakekeeper's real REST prefix, a warehouse UUID -- NOT the
`--warehouse` name -- then `GET <catalog-uri>/v1/<prefix>/namespaces/contract/views`)
to check whether the view is actually listed server-side, and
`fallback_reason` reports one of three outcomes accordingly:

- view listed -- `"duckdb-iceberg cannot read REST-catalog views (view
  EXISTS server-side)"` (today's true case, verified live above).
- view absent from the list, or the `contract` namespace itself 404s --
  `"contract view NOT FOUND server-side -- was apply-views run?"`, pointing
  at `docs/runbooks/ingestion-pipeline.md`. This is the ops-mistake case
  the old hardcoded reason would have silently misattributed to a
  duckdb-iceberg limitation.
- the REST check itself fails (network/auth/malformed response) --
  `"contract read failed; could not determine cause (REST check failed:
  <err>)"`, rather than guessing.

If `alice` is *also* unreadable, the script raises immediately with both
underlying errors -- there is no usable source, so no fallback reason to
disambiguate. See `extract_training_data.py`'s module docstring
("fallback_reason disambiguation") and `tools/tests/test_extract_training_data.py`'s
`TestResolveSource` for the full branching, unit-tested without a cluster.

## 4. Athena/SLURM mapping (old sbatch pattern -> new)

The old script ran via `alice_data_downloader.sh` on PLGrid Athena's A100
partition (128 GB RAM, 16 CPU, 6h walltime), doing the Flight
shard-and-bisect dance and writing chunked CSVs
(`--to_csv --chunked_csv 10`) because large scans over Flight were flaky
enough that production kept the chunked-CSV path rather than the
single-Parquet merge (which also had a `list.extend(str)` bug).

None of that machinery is needed anymore -- a DuckDB `COPY` per table is a
single bulk columnar read, not thousands of small shard queries, so there
is nothing to bisect and no chunking workaround to carry forward. The
`sbatch` wrapper itself maps 1:1, just running a much simpler command:

```bash
#!/bin/bash
#SBATCH --job-name=alice-extract
#SBATCH --partition=plgrid-gpu-a100
#SBATCH --time=6:00:00
#SBATCH --cpus-per-task=16
#SBATCH --mem=128G

source /path/to/.venv/bin/activate
python tools/extract_training_data.py \
  --output-dir "$SCRATCH/alice-training-data/$(date +%Y%m%d)" \
  --catalog-uri "$ALICE_CATALOG_URI" \
  --token "$ALICE_CATALOG_TOKEN" \
  --warehouse default
```

The resource request (A100/128GB/16CPU/6h) is carried over unchanged for
parity with the old job's footprint, but a bulk Parquet `COPY` is far
lighter than the old Flight/bisection/pandas-merge path -- expect this to
finish well inside the old walltime budget once running against a real
(non-kind) deployment; re-tune the SLURM request down once real timings are
observed at cyfronet cutover rather than carrying the old numbers forever.

## 5. The manifest: provenance the old script never had

`manifest.json` (written next to the Parquet files) records the selection asked for and the number of jobs it picked
(`selection`), the tables left out with their rows (`left_out`), and per table:

- `source` -- the fully-qualified table/view actually read (e.g.
  `lake.alice.job_info` or, once DuckDB supports Iceberg views,
  `lake.contract.job_info`)
- `source_schema` -- `"alice"` or `"contract"`
- `row_count` -- rows written to that table's Parquet file (from DuckDB's
  own `COPY` result, not a second scan)
- `snapshot_id` -- the **physical `alice.<table>`** Iceberg table's current
  snapshot ID at extraction time, via DuckDB's `iceberg_snapshots(...)`
  table function (no Trino round-trip, no direct REST catalog call needed
  for this). Always the physical table's snapshot, even when reading
  through a (future) `contract` view, because a view has no snapshot of
  its own and the view selects from that same base table.
- `fallback_reason` -- present only when the `contract` schema wasn't
  readable for that table (today: always, per section 3's known gap);
  explains exactly why and what column-naming implication that has
- one shared top-level `extracted_at` (UTC, `YYYY-MM-DDTHH:MM:SSZ`)

Old script: no equivalent record existed at all -- a training run's input
data had no way to answer "which snapshot of the lake produced this file"
after the fact. Keep `manifest.json` alongside any Parquet files you use
for a training run; it's the answer to "can I reproduce this exact input
later" (via Iceberg time-travel on the recorded `snapshot_id`, subject to
the maintenance CronWorkflow's snapshot-expiry window -- see
`docs/runbooks/backfill.md`'s "Snapshot retention" section for how long a
given snapshot ID stays queryable).

## 6. kind-verify integration: decided NOT to wire in (recorded)

The brief left kind-verify.sh integration optional, with an explicit
steer: don't add `duckdb` to the ingest image just to run a probe cheaply.
**Decision: skip it.** The ingest image has no `duckdb` today and this
recipe is deliberately standalone (`tools/README.md`) -- bloating the
image with a dependency the pipeline itself never uses, just to satisfy an
optional smoke probe, would cut against that. The live proof instead lives
here and in `tools/tests/`:

- **Pure logic** (arg parsing/validation, S3-endpoint-string parsing,
  SQL-literal escaping, manifest assembly): `python3 -m unittest discover
  -s tools/tests`, no cluster needed.
- **End-to-end**: the manual verification in section 3 above, run against
  this repo's kind cluster -- Parquet row counts matching the fixture's
  1000/1000/1000, snapshot IDs recorded, files re-opening correctly in a
  fresh DuckDB session (`SELECT count(*) FROM read_parquet(...)`).
  Re-run this manually whenever the recipe or the underlying catalog/view
  setup changes; there is no automated CI gate for it.

## 7. Troubleshooting

- **`IOException: Could not resolve hostname ... minio.minio.svc:9000`**:
  you're on kind and forgot `--s3-endpoint`/`--s3-access-key`/
  `--s3-secret-key` (section 3).
- **`CatalogException: Table with name <table> does not exist!` mentioning
  `lake.contract.<table>`**: expected today, not an error -- this is the
  known gap in section 3; the script catches this itself and falls back
  automatically, printing a `WARNING`. If you see this exception escape
  the script (rather than a `WARNING` line), something else changed;
  re-check `lake.alice.<table>` is queryable at all first.
- **`ParserException` around `ATTACH`**: DuckDB's `ATTACH` statement does
  not accept `?` placeholders in its option list -- if you're modifying
  `connect_catalog()`, keep credential values in `CREATE SECRET` (which
  does support parameter binding) and only hand-escape the `ATTACH`
  statement's own literals (warehouse name, catalog URI), same as the
  existing code.

## 8. CPU, memory and disk: what the columns mean

`lake.alice.trace` has one row a job with its totals, and `lake.alice.trace_usage` how the job got there: from the lines its
agent at CERN writes into the trace, at the start, every 10 minutes, at changes of state and at the end, for the job's last
run. The lists of a row have one length and order, a value for each line; they are empty where a trace has no such line, and
a trace without a row was written before the fetcher kept them, or while it could not write the table. It is extracted by
default, once the lake has it.

| `trace_usage` | what one value is |
|---|---|
| `run_seconds` | real time since the start of the run, seconds |
| `core_seconds` | CERN's own number: real time times the job's cores |
| `cpu_seconds` | CPU time since the start, all cores together, seconds |
| `cpu_percent` | `cpu_seconds` in percent of `core_seconds`: of the job's own cores, 0 to about 100, a mean since the start. For one interval: the difference of `cpu_seconds` by the difference of `core_seconds`, between two lines that differ |
| `memory_percent` | percent of the machine's memory |
| `rss_mb` | the PSS (shared pages counted in proportion), MiB |
| `virtual_mb` | the PSS plus swapped-out memory, MiB: not the size of the address space |
| `disk_mb` | size of the job's working directory, MB |

**The last lines of a course can repeat the measurement before:** `core_seconds`, `cpu_seconds`, memory and disk stand
still while `run_seconds` goes on. So the cores a job used are the difference of `core_seconds` by the difference of
`run_seconds` between two lines that differ, and not to be read at the last line.

In `trace`: `maxrss` is the PSS and `maxvirt` the PSS plus swapped-out memory, as above. `walltime` is core-seconds; the real
time that belongs to it is `finaltimestamp - startedtimestamp` (milliseconds), with the saving of the results
(`savingtimestamp - startedtimestamp` ends where the saving begins).

**At four sites the CPU time of many jobs begins with that of an EARLIER job on the same machine,** an error in CERN's job
agent (a control group that is used again without its counter going back to 0). The raw numbers are kept as they come. Of the
jobs with more than three lines, 27 December 2026: `ALICE::ORNL::ORNL` 74%, `ALICE::UPB::LCG` 63%, `ALICE::UiB::SLURM` 36%,
`ALICE::GSI::GSI` 10%; none seen elsewhere.

- **With `trace_usage`:** the job's own CPU time is `cpu_seconds[n] - cpu_seconds[1]`, the last value less the first. The
  jobs concerned are those with `cpu_seconds[1] > 60 + 2 * core_seconds[1]`; `cpu_percent` is of no use there.
- **With `trace` alone** (`cputime`, `cpuefficiency`, `aliencpuefficiency`; all there is for traces from before 27 December
  2026, 15:43 UTC) it cannot be repaired: **leave these columns out for the four sites.** Leaving out only what looks
  impossible is not enough: `cputime > 2 * walltime` finds 2.8% of all DONE jobs, but misses 64% of those concerned at
  ORNL, 43% at UPB and 83% at UiB. Elsewhere that rule is a fair one; below it there is no gap to cut at (13% of the jobs of
  more than 10 minutes are above 1.5).
- `walltime`, `maxrss`, `maxvirt`, disk and all times are not concerned.

## 9. Units of the times and of the memory numbers

| column | unit |
|---|---|
| `job_info.job_submit_timestamp` | **seconds** since 1970; 0 where CERN gave none |
| `trace.startedtimestamp`, `runningtimestamp`, `savingtimestamp`, `finaltimestamp`, `laststatuschangetimestamp` | **milliseconds** since 1970 |
| `job_info.last_update` | a timestamp without a time zone; it is UTC |
| `job_info.status_read_at`, `trace_read_at` | timestamps with a time zone (in `lake.alice.job_info`, not in the contract view) |
| `trace.maxrss`, `maxvirt` | **bytes** |
| `trace_usage` (section 8) | memory in **MiB** (`rss_mb`, `virtual_mb`): a `maxrss` of 1,048,576 is an `rss_mb` of 1. `disk_mb` in MB |

They stay as they are, seconds beside milliseconds: the training library relies on them.

## 10. The history of every job's status

`lake.alice.job_status_changes` (the view `lake.contract.job_status_changes` has the same names) has one row for every change
of status of every job, also of jobs that never ran: `job_id`, `status_id`, `status` (as in `job_info`), `status_time`, `host`,
`written_at`, `seq`. It begins on 25 December 2026, so a job from before has only its later steps. It is cut by the day of
`status_time`: bound a query by it. `trace` has only a job's LAST run; this table has every one.

The queries below are Trino's. **Bound each by `status_time`, a few days at a time:** with months in the table they
would not fit into Trino's memory. Change the dates.

**Core time lost in attempts that failed, beside that of the attempts that ended well.** An attempt begins with
`STARTED`; it is lost if it did not reach `DONE` and an error, or being put back to `WAITING`, comes before the next one. The cores are those the
job's last run asked for, which is not always what it got. A `ZOMBIE`'s hours are too many: it is noticed late.

```sql
WITH marked AS (
  SELECT job_id, status, status_time,
         count_if(status = 'STARTED') OVER (PARTITION BY job_id ORDER BY status_time, seq) AS attempt
  FROM lake.alice.job_status_changes
  WHERE status_time >= TIMESTAMP '2026-12-26 00:00:00 UTC' AND status_time < TIMESTAMP '2026-12-28 00:00:00 UTC'
), attempts AS (
  SELECT job_id, min(status_time) FILTER (WHERE status = 'STARTED') AS started,
         min(status_time) FILTER (WHERE status LIKE 'ERROR%' OR status IN ('WAITING', 'KILLED', 'EXPIRED', 'ZOMBIE')) AS lost,
         min(status_time) FILTER (WHERE status IN ('DONE', 'DONE_WARN')) AS done
  FROM marked WHERE attempt > 0 GROUP BY job_id, attempt
)
SELECT IF(a.done IS NULL, 'lost', 'ended DONE') AS attempts_that, count(*) AS attempts,
       sum(date_diff('second', a.started, coalesce(a.done, a.lost)) * t.requestedcpus) / 3600.0 AS core_hours
FROM attempts a JOIN lake.alice.trace t ON t.job_id = a.job_id
WHERE a.lost IS NOT NULL OR a.done IS NOT NULL
GROUP BY 1;
```

**How long jobs wait before they start.**

```sql
WITH jobs AS (
  SELECT job_id, min(status_time) FILTER (WHERE status = 'WAITING') AS queued,
         min(status_time) FILTER (WHERE status = 'STARTED') AS started
  FROM lake.alice.job_status_changes
  WHERE status_time >= TIMESTAMP '2026-12-26 00:00:00 UTC' AND status_time < TIMESTAMP '2026-12-28 00:00:00 UTC'
  GROUP BY job_id
)
SELECT date_trunc('day', started) AS day, count(*) AS jobs,
       approx_percentile(date_diff('second', queued, started), 0.5) AS median_seconds,
       approx_percentile(date_diff('second', queued, started), 0.95) AS p95_seconds
FROM jobs WHERE queued < started GROUP BY 1 ORDER BY 1;
```

**The jobs that the history knows and `job_info` does not,** by their last status in the time asked about. These are
mostly jobs that still wait, and master jobs (`SPLIT`, later `DONE`), which never run themselves. Hardly any job ends
without having started.

```sql
WITH history AS (
  SELECT job_id, max_by(status, status_time) AS status, bool_or(status = 'STARTED') AS started
  FROM lake.alice.job_status_changes
  WHERE status_time >= TIMESTAMP '2026-12-26 00:00:00 UTC' AND status_time < TIMESTAMP '2026-12-28 00:00:00 UTC'
  GROUP BY job_id
)
SELECT h.status, h.started, count(*) AS jobs
FROM history h LEFT JOIN lake.alice.job_info j ON j.job_id = h.job_id
WHERE j.job_id IS NULL
GROUP BY 1, 2 ORDER BY jobs DESC;
```

## 11. One example for each table

`extract` stands for the tool with where the lake is:

```bash
extract() { python tools/extract_training_data.py --catalog-uri "$ALICE_CATALOG_URI" --token "$ALICE_CATALOG_TOKEN" "$@"; }
```

(with the `--s3-...` options of section 2 in production). The SQL is Trino's, on the lake itself; change the dates.

**`job_info`: how the jobs of a day ended.**

```sql
SELECT status, count(*) AS jobs FROM lake.alice.job_info
WHERE last_update >= TIMESTAMP '2027-01-03 00:00:00' AND last_update < TIMESTAMP '2027-01-04 00:00:00'
GROUP BY status ORDER BY jobs DESC;
```

```bash
extract --output-dir out --tables job_info --from-day 2027-01-03 --to-day 2027-01-03
```

**`trace`: what the finished jobs of each site used.** `walltime` is core-seconds (section 8); `maxrss` is not the peak.

```sql
SELECT j.site, count(*) AS jobs, avg(t.walltime / nullif(t.requestedcpus, 0)) AS elapsed_seconds,
       max(t.maxrss) / 1073741824.0 AS maxrss_gib
FROM lake.alice.trace t JOIN lake.alice.job_info j ON j.job_id = t.job_id
WHERE j.status = 'DONE' AND j.last_update >= TIMESTAMP '2027-01-03 00:00:00' AND j.last_update < TIMESTAMP '2027-01-04 00:00:00'
GROUP BY j.site ORDER BY jobs DESC;
```

```bash
extract --output-dir out --tables job_info,trace --from-day 2027-01-03 --to-day 2027-01-03
```

**`mon_jdls_parsed`: the time a job asks for beside the time it takes,** by program.

```sql
SELECT d.jdl__executable, count(*) AS jobs, avg(TRY_CAST(d.jdl__ttl AS double)) AS asked_seconds,
       avg(t.walltime / nullif(t.requestedcpus, 0)) AS elapsed_seconds
FROM lake.alice.mon_jdls_parsed d JOIN lake.alice.trace t ON t.job_id = d.job_id
GROUP BY d.jdl__executable ORDER BY jobs DESC LIMIT 20;
```

```bash
extract --output-dir out --tables mon_jdls_parsed,trace --from-day 2027-01-03 --to-day 2027-01-09
```

**`trace_usage`: the jobs that used the most memory,** over all the lines of their last run.

```sql
SELECT u.job_id, max(l.mib) AS rss_mib, count(*) AS lines
FROM lake.alice.trace_usage u CROSS JOIN UNNEST(u.rss_mb) AS l(mib)
GROUP BY u.job_id ORDER BY rss_mib DESC LIMIT 10;
```

```bash
extract --output-dir out --tables trace_usage --job-ids 3100000000:3100999999
```

**`job_status_changes`: how many jobs needed how many attempts.**

```sql
SELECT attempts, count(*) AS jobs
FROM (
  SELECT job_id, count(*) AS attempts FROM lake.alice.job_status_changes
  WHERE status = 'STARTED'
    AND status_time >= TIMESTAMP '2027-01-03 00:00:00 UTC' AND status_time < TIMESTAMP '2027-01-05 00:00:00 UTC'
  GROUP BY job_id
) AS per_job
GROUP BY attempts ORDER BY attempts;
```

```bash
extract --output-dir out --tables job_info,job_status_changes --from-day 2027-01-03 --to-day 2027-01-04
```

**`job_counts`: how busy each site was,** by day.

```sql
SELECT site, date_trunc('day', "at") AS day, avg(running) AS running, avg(waiting) AS waiting
FROM lake.alice.job_counts GROUP BY 1, 2 ORDER BY 1, 2;
```

```bash
extract --output-dir out --tables job_counts --from-day 2027-01-03 --to-day 2027-01-09
```

**`site_names`: traces by the site that `job_counts` knows.**

```sql
SELECT n.site, count(*) AS traces
FROM lake.alice.trace t JOIN lake.alice.site_names n ON n.trace_site = t.site
GROUP BY n.site ORDER BY traces DESC;
```

```bash
extract --output-dir out --tables trace,site_names,job_counts
```

**`site_sonar`: the tests of the node a job ran on.** `last_updated` is in seconds, the trace's times in milliseconds.

```sql
SELECT t.job_id, max(s.last_updated) AS tested_at
FROM lake.alice.trace t JOIN lake.alice.site_sonar s ON s.hostname = t.host AND s.last_updated < t.startedtimestamp / 1000
GROUP BY t.job_id LIMIT 10;
```

```bash
extract --output-dir out --tables trace,site_sonar
```
