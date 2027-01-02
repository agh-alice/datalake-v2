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
| `trace_text` | a job: the text of its trace, without what is kept elsewhere | finding an error message; what happened in a run | no: large, about 7 KB a job, at most 512 KiB |
| `job_status_changes` | a change of a job's status (section 10) | waiting times, failures and repeated attempts, jobs that never ran | no |
| `job_counts` | a site in a minute: CERN's count of jobs running and waiting | how busy a site was | no |
| `site_names` | a name that a trace gives a site, and the site | joining `job_counts` with `trace` | no |
| `site_sonar` | a measurement of a worker node (`host_id`, `last_updated`), from 24 December 2026 | what hardware and system a job ran on; loaded every night | no |

## 1. Quickstart (PhD-student persona)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install duckdb==2.0.1          # only dependency -- no pandas, no pyarrow; without AVX2: 1.5.6 (tools/README.md)
```

```bash
read -rs ALICE_CATALOG_TOKEN && export ALICE_CATALOG_TOKEN    # typed unseen, and not kept in the shell's history
python tools/extract_training_data.py \
  --output-dir ./training-data \
  --catalog-uri http://<lakekeeper-host>:8181/catalog \
  --warehouse default
```

**No key and no token goes on the command line:** everybody on a shared machine can read it there, and the shell keeps
it. The token comes from `ALICE_CATALOG_TOKEN`; the S3 key, where one is needed (section 2), from a file or from the
environment.

Produces, in `./training-data/`:

- a Parquet file for each table with one row a job: `job_info.parquet`, `trace.parquet`,
  `mon_jdls_parsed.parquet` and, where the lake has it, `trace_usage.parquet`
- `manifest.json` -- row counts, Iceberg snapshot IDs, extraction
  timestamp (see section 5)

`--tables` takes other tables, or `all`. What is not taken is named at the end, with its number of rows. Every other
flag has a sane default except `--catalog-uri`, which is deployment-specific and always required, as the token is.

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
- The smallest and largest `job_id` of the jobs picked are in each table's query. Measured on the lake from a VM with
  DuckDB 1.5.6, 27 December 2026: the jobs of 26 December, 488,555 (Trino counts the same), `job_info`, `trace` and
  `trace_usage` in 10 s, the descriptions in another 10. How much of that the bounds save has not been measured.

### Which day to take

**Wait for the sign.** `lake.contract.days_ready` has a row for each UTC day since 25 December 2026 and table:
`ready` is true, false, or NULL where that is not known, which is not bad. **Take every day that is ready and that you
have not done yet, never "yesterday".** A day's sign for jobs and history comes with the night of the next day (about
02:45 UTC), for descriptions, traces, courses and texts a night later. A night that is late or fails brings nothing, and
a later one all of it. The days are those of `--from-day` and `--to-day` above; of `job_status_changes` those of
`status_time`, of `site_sonar` those of CERN's files: such a day is ready once its file is in the table, usually from
the run of 23:30 UTC on, and a day without a file stays NULL and holds up no other.

```sql
SELECT day FROM lake.contract.days_ready
WHERE table_name IN ('job_info', 'mon_jdls_parsed', 'trace') AND ready
GROUP BY day HAVING count(*) = 3 ORDER BY day;
```

**`ready` = false says that something is lacking up to that day, not that this day is bad, and true does not judge the
contents.** A day by `job_info.last_update` goes on moving after it is ready, as jobs run again (30 December: 800,949
jobs then, 785,662 on 1 January), so whoever takes day after day chooses by the history of states or sees jobs twice.

**Ready is not faultless.** It says that the lake has what reached us. What is wrong or lacking in that is listed in
`docs/data/faults.yaml`: **note the commit of that list with each training run**
(`git log -1 --format=%h -- docs/data/faults.yaml`). An entry says by table what a program does with the rows of its
days (`effect`), with the columns, the condition in Trino's SQL (`rows`) and the right value (`cure`) where there is
one; the head of the file says how to read them, and that a program skips an entry which another one `replaces`. Four
things from it for any model: **do not learn from or count over 22 to 27 December** in `job_info`, `trace` and the
descriptions, where most short jobs are missing; take the outcome of a job from `job_info`, its start and end from
`trace`, and the history for the times in between, **except where `job_info` says `KILLED` and the history has an ending
with no start after it: that is how the run ended** (`killed-after-its-end`); `job_info` does not count submissions; the
history has holes at CERN's peaks.

## 2. Where it can run today

**Only inside the cluster, or through `kubectl port-forward` (section 3).** The production
lake exists since 2026-12-22, but nothing leads to it from outside: Trino and Lakekeeper
have no route, and their network policies admit only our own pods. Lakekeeper runs without
authentication, so it cannot simply be given a route either: whoever reaches it can delete.
How students on the HPC cluster are to read the lake is an open decision (a login in front of
Trino and Lakekeeper, or a nightly export as Parquet into a bucket with a read-only key).
The Slurm example below needs a catalogue address that does not exist yet.

- `--s3-endpoint` (section 3) switches the script to an S3 key of its own. On kind
  that is a workaround for names that only resolve inside the cluster. **In
  production it is required:** Cyfronet's S3 is set up without STS, so Lakekeeper
  has no credentials to hand out (`docs/runbooks/bootstrap-cyfronet.md` §8), and
  `--s3-region` is `us-east-1`.
- **That key is not given to students or anybody else.** It is long-lived, and it
  can delete what is in our buckets. What they get instead is open.
- The key comes from a file that only you can read, `--s3-key-file` (an AWS
  credentials file), or from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`:

  ```bash
  (umask 077; cat > ~/.alice-s3-key)    # paste the three lines, then Ctrl-D
  # [default]
  # aws_access_key_id = ...
  # aws_secret_access_key = ...
  ```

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
export AWS_ACCESS_KEY_ID=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootUser}' | base64 -d)
export AWS_SECRET_ACCESS_KEY=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootPassword}' | base64 -d)
export ALICE_CATALOG_TOKEN=dummy    # this kind cluster's Lakekeeper accepts any text
```

Run the extraction:

```bash
python tools/extract_training_data.py \
  --output-dir ./training-data \
  --catalog-uri http://127.0.0.1:18181/catalog \
  --warehouse default \
  --s3-endpoint http://127.0.0.1:19000 \
  --s3-region local-01
```

This kind cluster's Lakekeeper accepts any non-empty Bearer token
("Bearer-anything" -- no real OAuth2 configured). A real deployment needs a real
Bearer token issued by whatever's guarding Lakekeeper.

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

### The contract's column names

The columns come out under the names that the training library uses (`LPMPassName`, `TTL`, `Packages`, ...), those of
the views `lake.contract.*` that `alice-ingest apply-views` publishes. **DuckDB cannot run these views as they are:** 1.5
reads no Iceberg views (seen), and 2.x only one that carries SQL in its own dialect (`no SQL representation with dialect
'duckdb'`, seen), while ours are written by Trino. A second representation beside Trino's would not help 1.5, and by the
sources would break `apply-views`: Trino's `CREATE OR REPLACE VIEW` writes only its own, and Iceberg refuses a replace
that drops a dialect
([`replace.drop-dialect.allowed`](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/view/ViewProperties.java),
false by default; not tried on our Trino). So the tool reads the view's SQL from the catalogue (`GET .../namespaces/contract/views/<table>`, the
current version) and has DuckDB run it.

A table without a view (`job_counts`, `site_names`, `site_sonar`) is taken from `lake.alice` under its own names, and so
is one whose view cannot be had: one line at the end names those tables, and `manifest.json` says why
(`fallback_reason`: `apply-views` has not run, the catalogue did not answer, or DuckDB refused the SQL). A table taken
from `lake.alice` comes without dlt's two columns, `_dlt_load_id` and `_dlt_id`.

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
  --warehouse default    # ALICE_CATALOG_TOKEN is in the job's environment, not written into this script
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
- `snapshot_id`, `snapshot_committed_at` -- the Iceberg snapshot of the **physical `alice.<table>`** that is in the
  file, also when it was read through the `contract` view, which has no snapshot of its own. The catalogue is asked
  before and after: when a nightly has committed in between, the table is read again
- `bytes`, `sha256` -- of the Parquet file, so that a file can be told to be this one
- `fallback_reason` -- present only when the table was taken from `lake.alice`,
  under its own column names: why
- one shared top-level `extracted_at` (UTC, `YYYY-MM-DDTHH:MM:SSZ`)
- `run` and `tool_sha256` -- this run's number, and which version of the tool it was

**Who has downloaded what:** our S3 keeps no log of its readers. The tool tells the catalogue its run as its user agent,
`alice-extract/<tool> (run=<number>)`, and Lakekeeper's log, 90 days in Loki, has that line with every table opened:

```logql
{k8s_container_name="lakekeeper"} |= "alice-extract" | json | line_format "{{.time}} {{.user_agent}} {{.entities}}"
```

The rows and bytes are in the manifest under the same number.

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
  you're on kind and forgot `--s3-endpoint` (section 3).
- **A `WARNING` that some columns have the lake's own names:** `manifest.json` says why, per table
  (section 3, "The contract's column names").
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
| `core_seconds` | CERN's own number: real time times the job's cores. Not cut off, as `trace.walltime` is |
| `cpu_seconds` | CPU time since the start, all cores together, seconds |
| `cpu_percent` | `cpu_seconds` in percent of `core_seconds`: of the job's own cores, 0 to about 100, a mean since the start. For one interval: the difference of `cpu_seconds` by the difference of `core_seconds`, between two lines that differ |
| `memory_percent` | percent of the machine's memory |
| `rss_mb` | the PSS (shared pages counted in proportion), MiB |
| `virtual_mb` | the PSS plus swapped-out memory, MiB: not the size of the address space |
| `disk_mb` | size of the job's working directory, MiB |
| `rss_max_mb`, `virtual_max_mb`, `disk_max_mb` | the greatest value so far of the three above, from all of CERN's measurements. NULL in rows from before the collector kept them |

**The last lines of a course can repeat the measurement before:** `core_seconds`, `cpu_seconds`, memory and disk stand
still while `run_seconds` goes on. So the cores a job used are the difference of `core_seconds` by the difference of
`run_seconds` between two lines that differ, and not to be read at the last line.

**`trace.maxrss` and `maxvirt` are NOT the job's peak.** CERN measures every 30 seconds and writes a line every 10
minutes; these two are the greatest of the written lines. Of 339 jobs, 80 had a true peak more than 10% higher, and at
the 90th percentile it was 42% higher. **The peak is the last value of `rss_max_mb`** (and of `virtual_max_mb`). For jobs
from before those lists there is no way to it: whoever sets a memory limit from `maxrss` needs a margin.

In `trace`: `maxrss` is the PSS and `maxvirt` the PSS plus swapped-out memory, as above. `walltime` is core-seconds; the real
time that belongs to it is `finaltimestamp - startedtimestamp` (milliseconds), with the saving of the results
(`savingtimestamp - startedtimestamp` ends where the saving begins).

**`walltime` is cut off at seven days of core time.** The parser in our fetcher takes no line of 604,800 core-seconds or
more, and goes on with the one before: that is 2.6 hours with 64 cores, 10.5 with 16 and 21 with 8. `cputime` and both
efficiencies stop with it, and `cputime` once more by itself at 604,800 seconds; `maxrss` and `maxvirt` do not. Of the
traces that ended from 29 to 31 December 2026 this concerns 2,930 of 3,027 with 64 cores, 147 of 1,330 with 16 and 31 of
785,602 with 8. So a job of 64 cores that seems to have used 39 did have its 64. The two timestamps and
`trace_usage.core_seconds` are right.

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
- `walltime`, `maxrss`, `maxvirt`, disk and all times are not concerned by this.

## 9. Units of the times and of the memory numbers

| column | unit |
|---|---|
| `job_info.job_submit_timestamp` | **seconds** since 1970; 0 where CERN gave none |
| `trace.startedtimestamp`, `runningtimestamp`, `savingtimestamp`, `finaltimestamp`, `laststatuschangetimestamp` | **milliseconds** since 1970 |
| `job_info.last_update` | a timestamp without a time zone; it is UTC |
| `job_info.status_read_at`, `trace_read_at` | timestamps with a time zone |
| `trace.maxrss`, `maxvirt` | **bytes** |
| `trace_usage` (section 8) | memory and disk in **MiB**, though the names say `mb`: a `maxrss` of 1,048,576 is an `rss_mb` of 1 |

They stay as they are, seconds beside milliseconds: the training library relies on them.

**Three columns of `job_info` from the collector**, since 28 December 2026, 03:37:22 UTC, and NULL for jobs from before:

| column | what it says |
|---|---|
| `resubmissions` | how often the job was put back; 0 is its first run (agrees with the history of statuses, section 10, for 97.6% of 30,506 ended jobs) |
| `error_code` | how the program ended: mostly 143 with `ERROR_E` (ended by signal 15) and 21 with `ERROR_V` (the validation's exit code). Hardly ever with `DONE` (19 of 750,926 on 30 December 2026). Why CERN's agent ended a job is only in `trace_text` (section 11) |
| `price` | a whole number, kept as `real`: 1 for 71% of jobs, 2 for 18%, up to 1,000,000 |

`lake.alice.job_info` also has `priority`, which the contract's view leaves out: it was 0 in every one of 48,370 real
statuses.

### What every column means: `docs/data/columns.yaml`

**[The list](../data/columns.yaml) has every column with its meaning, its unit, from when on in a job's life it is known, whether it
changes afterwards, how we know, and where its name misleads.** A program can read it.

- **A model that predicts at submission** takes the columns with `known_from: submission` and `changes: never`, and of the
  tables with a `row_time` the rows from before that moment. Everything else tells it, more or less openly, how the job
  ended.
- **`meaning: unknown`** is meant: nobody has established it, and `looked_at` says what was seen. Whoever finds one out
  writes it there, with the source, and lowers the number in `hack/tests/test_columns_list.py`.
- **A meaning or a unit never changes in place.** What is to mean something else becomes a new column with a name of its
  own, listed before it comes, and the old one stays as it is. What was understood wrongly is corrected in the list, in a
  pull request that says so.

## 10. The history of every job's status

`lake.alice.job_status_changes` (the view `lake.contract.job_status_changes` has the same names) has one row for every change
of status that reached us, also of jobs that never ran; it lacks some, most at CERN's peaks (`docs/data/faults.yaml`).
Its columns: `job_id`, `status_id`, `status` (as in `job_info`), `status_time`, `host`,
`written_at`, `seq`. It begins on 25 December 2026, so a job from before has only its later steps. It is cut by the day of
`status_time`: bound a query by it. `trace` has only a job's LAST run; this table has every one.

**`KILLED` is not in it:** CERN's stream does not send it (0 of 11 million changes, 28 December 2026). A job killed while it
ran ends here with `RUNNING`, as if it went on for ever. `job_info.status` has it: join that before counting what still runs,
or what an attempt has cost.

**`host` is not the worker node** but the machine of the site's computing element, from which the job's agent was sent out:
66 names on 30 December 2026, where `trace.host` has thousands. It is no key for `site_sonar`. It stands for the site: 99.9%
of the jobs of one name have one `trace.site`. So it gives the site of EVERY run, and from its start on.

**`WAITING` is there for about one job in three** (35, 33 and 41% of those that started on 28, 29 and 30 December 2026).
CERN's stream does not send the others; why some have it is not known. They are no fair sample: on 30 December jobs with it
had waited 32 seconds in the median of their first runs, jobs without it 4 hours.

The queries below are Trino's. **Bound each by `status_time`, a few days at a time:** with months in the table they
would not fit into Trino's memory. Change the dates.

**Core time lost in attempts that failed, beside that of the attempts that ended well.** An attempt begins with
`STARTED`; it is lost if it did not reach `DONE` and an error, or being put back to `WAITING`, comes before the next one. The cores are those the
job's last run asked for, which is what it got. A `ZOMBIE`'s hours are too many: it is noticed late. An attempt whose end the
history lacks is in neither line.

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

**How long jobs wait before they start.** Not from `WAITING` (above), but from the submission to the start. Only of first
runs, as the time of submission stays when a job is put back; for a subjob it is its master's, about a second before its own.
A job that still waits or runs is not in it.

```sql
SELECT date_trunc('day', from_unixtime(t.startedtimestamp / 1000)) AS day, count(*) AS jobs,
       approx_percentile(t.startedtimestamp / 1000 - j.job_submit_timestamp, 0.5) AS median_seconds,
       approx_percentile(t.startedtimestamp / 1000 - j.job_submit_timestamp, 0.95) AS p95_seconds
FROM lake.alice.trace t JOIN lake.alice.job_info j ON j.job_id = t.job_id
WHERE t.startedtimestamp >= 1798502400000 AND t.startedtimestamp < 1798675200000  -- 29 and 30 December 2026, UTC
  AND j.resubmissions = 0 AND j.job_submit_timestamp > 0
GROUP BY 1 ORDER BY 1;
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
extract() { python tools/extract_training_data.py --catalog-uri "$ALICE_CATALOG_URI" "$@"; }
```

(with the token in `ALICE_CATALOG_TOKEN`, and in production `--s3-endpoint` and `--s3-key-file`, section 2). The SQL is Trino's, on the lake itself; change the dates. The
extracted files have the contract's names (section 3); they differ from the lake's own only for the job's description.

**The target of a run-time model is `finaltimestamp - startedtimestamp`** (milliseconds): from the start to the end,
with the saving of the results in it, as a TTL must have. Computing alone is `savingtimestamp - startedtimestamp`.
`walltime / requestedcpus` is the first of the two: within 10% of it for 95.7% of 3.4 million `DONE` jobs, for 99.5% of
those above an hour and 74.2% of those under ten minutes, and it does not hold for jobs with 64 cores, whose `walltime`
is cut off (section 8; measured on the lake, 27 December 2026).

**The end of a killed job is estimated.** Since 28 December 2026, 17:32 UTC, a job that CERN kills while it runs has its row
in `trace`, too, and `finaltimestamp` is then the time of the last line of its trace, up to some ten minutes before the true
end. Such a row has `savingtimestamp <= 0` (or `laststatuschangetimestamp < finaltimestamp`, if it was killed while saving,
not seen yet); no ordinary row has either. Of 28 December there are 3,249. They are no finished runs: a model trained on
`status = 'DONE'` does not meet them, and one that wants them has to treat their time as "at least so long".

**`job_info`: how the jobs of a day ended.**

```sql
SELECT status, count(*) AS jobs FROM lake.alice.job_info
WHERE last_update >= TIMESTAMP '2027-01-03 00:00:00' AND last_update < TIMESTAMP '2027-01-04 00:00:00'
GROUP BY status ORDER BY jobs DESC;
```

```bash
extract --output-dir out --tables job_info --from-day 2027-01-03 --to-day 2027-01-03
```

**`trace`: what the finished jobs of each site used.** `maxrss` is not the peak (section 8).

```sql
SELECT j.site, count(*) AS jobs, avg((t.finaltimestamp - t.startedtimestamp) / 1000.0) AS elapsed_seconds,
       max(t.maxrss) / 1073741824.0 AS maxrss_gib
FROM lake.alice.trace t JOIN lake.alice.job_info j ON j.job_id = t.job_id
WHERE j.status = 'DONE' AND t.startedtimestamp > 0
  AND j.last_update >= TIMESTAMP '2027-01-03 00:00:00' AND j.last_update < TIMESTAMP '2027-01-04 00:00:00'
GROUP BY j.site ORDER BY jobs DESC;
```

```bash
extract --output-dir out --tables job_info,trace --from-day 2027-01-03 --to-day 2027-01-03
```

**`mon_jdls_parsed`: the time a job asks for beside the time it takes,** by program.

```sql
SELECT d.Executable, count(*) AS jobs, avg(TRY_CAST(d.TTL AS double)) AS asked_seconds,
       avg((t.finaltimestamp - t.startedtimestamp) / 1000.0) AS elapsed_seconds
FROM lake.contract.mon_jdls_parsed d
JOIN lake.alice.trace t ON t.job_id = d.job_id
JOIN lake.alice.job_info j ON j.job_id = d.job_id
WHERE j.status = 'DONE' AND t.startedtimestamp > 0
GROUP BY d.Executable ORDER BY jobs DESC LIMIT 20;
```

```bash
extract --output-dir out --tables mon_jdls_parsed,trace,job_info --from-day 2027-01-03 --to-day 2027-01-09
```

**`trace_usage`: the jobs that used the most memory** in their last run. The peak comes from `rss_max_mb` (section 8);
jobs from before the collector kept it, 28 December 2026, 02:33 UTC, have none and are not in this list.

```sql
SELECT u.job_id, max(l.mib) AS peak_rss_mib
FROM lake.alice.trace_usage u CROSS JOIN UNNEST(u.rss_max_mb) AS l(mib)
GROUP BY u.job_id ORDER BY peak_rss_mib DESC LIMIT 10;
```

```bash
extract --output-dir out --tables trace_usage --job-ids 3100000000:3100999999
```

**`trace_text`: the failed jobs whose trace speaks of a segmentation violation,** with the line that does.

```sql
SELECT t.job_id, regexp_extract(t.text, '.*egmentation.*') AS line
FROM lake.alice.trace_text t JOIN lake.alice.job_info j ON j.job_id = t.job_id
WHERE j.status LIKE 'ERROR%' AND t.text LIKE '%egmentation%'
  AND j.last_update >= TIMESTAMP '2027-01-03 00:00:00' AND j.last_update < TIMESTAMP '2027-01-04 00:00:00'
LIMIT 20;
```

```bash
extract --output-dir out --tables job_info,trace_text --from-day 2027-01-03 --to-day 2027-01-03
```

**Why CERN's agent ended a job** stands nowhere else. Of jobs that ran once, as a text has all runs of a job:

```sql
SELECT CASE WHEN regexp_like(x.text, 'running for longer than its TTL|Execution aborted by timeout') THEN 'over its time'
            WHEN x.text LIKE '%has been below threshold for the last 15 minutes%' THEN 'hardly any CPU used for 15 minutes'
            WHEN regexp_like(x.text, 'MB memory .right now|due to memory overconsumption|due to OOM') THEN 'too much memory'
            WHEN x.text LIKE '%MB of diskspace%' THEN 'too much disk space'
            ELSE 'not said' END AS reason, count(*) AS jobs
FROM lake.alice.job_info j JOIN lake.alice.trace_text x ON x.job_id = j.job_id
WHERE j.status = 'ERROR_E' AND j.error_code IN (137, 143) AND j.resubmissions = 0
  AND j.last_update >= TIMESTAMP '2026-12-30 00:00:00' AND j.last_update < TIMESTAMP '2026-12-31 00:00:00'
GROUP BY 1 ORDER BY 2 DESC;
```

On that day 1,843, 1,104, 8 and 8 jobs, and 32 without a reason. Of most `KILLED` jobs (579 of 654) the text does not say why. The words are
those of JAliEn's agent ([`JobAgent.java`](https://gitlab.cern.ch/jalien/jalien/-/blob/9451343b8e2fdb9aceb48b8a5a47a4b37c8be4ae/src/main/java/alien/site/JobAgent.java), read on 1 January 2027); a new version can change them.

**Not every `text` is a job's text.** Where none was kept, it holds the collector's own words: `text withheld: KIND`
(it found something in the trace that gives access to something) or `text not kept: could not be made`. Leave these
out before training on texts or counting in them:

```sql
SELECT job_id, text FROM lake.alice.trace_text
WHERE text NOT LIKE 'text withheld: %' AND text <> 'text not kept: could not be made';
```

An empty `text` means that nothing of the trace is left beside the lines kept elsewhere. A trace longer than 512 KiB
is shortened in its middle, with a line `text shortened: N bytes are left out here`. The longest texts are those of the
jobs with the most runs, which have what every run did: of 9,785 real texts 15 had 310 to 354 KB, jobs that CERN had
put back 24 to 26 times.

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

**`site_sonar`: the node a job ran on.** One row is one measurement of a host, some 340 columns `<test>__<field>`
(`cpu_info__cpu_model_name`, `ram_info__ram_kb_memtotal`, `lhcbmarks__lhcbmarks`, ...; lists as JSON text).
`ingest/src/alice_ingest/sitesonar_fields.py` is the list of them, and says where a name misleads.
`last_updated_ms` is when the host was measured, in milliseconds as the trace's times are.

**Join by the name.** `trace.host` is the host's name. A few names are two hosts (12 on 1 January 2027, 0.3% of the
jobs); the two of a name agree in processor and in their number, so the name is enough. **But not at RAL:** there the host in
a trace has a part in front that changes, and what follows its last `-` is the name that Site Sonar has. As it stands
none of RAL's 46,526 jobs of 22 to 31 December 2026 finds its host, with that rule all do. Only for RAL: other sites have
names with a `-` in them.

**Take what was known when the job started,** not what was measured before: a measurement reaches the lake hours or
days later. `source_file` is CERN's time, when the file that brought the row was made (seconds). `loaded_at_ms` is
ours, when the load wrote the row (NULL where that was before the column came). For days before 1 January 2027 our load
made the rows up later than it would have every night: there, known by then is `source_file` and some 90 minutes.

One day of jobs, one row a job, the jobs that find no measurement included:

```sql
WITH jobs AS (
  SELECT job_id, IF(site = 'ALICE::RAL::LCG', regexp_extract(host, '[^-]+$'), host) AS host, startedtimestamp
  FROM lake.alice.trace
  WHERE startedtimestamp >= 1798416000000 AND startedtimestamp < 1798502400000  -- 28 December 2026, UTC
),
known AS (
  SELECT hostname, host_id, last_updated_ms, (source_file + 5460) * 1000 AS known_ms,
         cpu_info__cpu_model_name AS cpu, cpu_info__cpu_logical_cores_count AS cpus,
         ram_info__ram_kb_memtotal AS mem_kb, lhcbmarks__lhcbmarks AS bench
  FROM lake.alice.site_sonar
  WHERE source_file >= 1798416000 - 8 * 86400 AND source_file < 1798502400  -- CERN keeps a result for 7 days
),
found AS (
  SELECT j.job_id, j.startedtimestamp, k.last_updated_ms, k.cpu, k.cpus, k.mem_kb, k.bench,
         row_number() OVER (PARTITION BY j.job_id ORDER BY k.last_updated_ms DESC, k.host_id) AS nth
  FROM jobs j LEFT JOIN known k ON k.hostname = j.host AND k.known_ms < j.startedtimestamp
)
SELECT job_id, (startedtimestamp - last_updated_ms) / 3.6e6 AS age_hours, cpu, cpus, mem_kb, bench
FROM found WHERE nth = 1;
```

For a day of jobs from 2 January 2027 on, `known_ms` is `coalesce(loaded_at_ms, (source_file + 5460) * 1000)`. The
column is there once a night has run with the image that writes it.

```bash
extract --output-dir out --tables trace,site_sonar
```
