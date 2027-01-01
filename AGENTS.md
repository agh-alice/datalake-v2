# Working on datalake-v2

Start here if you change how ALICE job data is processed. The infrastructure is
deployed and has run end to end on the real system; this page says how to use it.

```
CERN (MonALISA, JAliEn) -> collector, fetcher -> landing (PostgreSQL) -> ingest -> lake (Iceberg on S3) -> Trino -> consumers
```

## State, 2026-12-24

- **V2 is in development, but four tables of the lake are not wiped any more** (the owner, 1 January 2027):
  `job_status_changes`, `job_info`, `mon_jdls_parsed` and `trace`. From 6 January 2027 the lake has the only copy of
  old jobs. Break and repeat freely otherwise, and never touch generation 1, the production system.
- Everything runs, the nightly (02:00 UTC) and Site Sonar (23:30 UTC) included. After a nightly all jobs in the
  database are compared with the lake: 1,549,275 on 2026-12-24, none missing, none double.
- **Short interruptions are normal until the new control plane is in place**: machines are replaced one at a time, for
  minutes each. The nightly goes on where it stopped; after a database failover the next one reads everything again
  (39 minutes instead of about 10).
- PostgreSQL 19 runs the catalogue; `landing` follows on 2026-12-25.
- Merging to `main` deploys the charts to the real cluster within minutes. **Code in
  `ingest/src` runs only when `images.ingest` has a new digest** (below). This repository
  is public: no addresses, keys or job data in it.
- **Nobody outside the cluster can read the lake yet**: `docs/runbooks/ml-extraction.md`, 2.

## Access

A kubeconfig that can do everything in our three namespaces and nothing elsewhere: the
platform repository, `access/datalake-developer.yaml` and `access/README.md`. Do not use the
cluster's administrator file for daily work: other people's projects run there too.

## Whose is what

| Yours: what happens to the data | Infrastructure: ask before changing |
|---|---|
| `ingest/src`, `ingest/tests`: loading, JDL parsing, retention, views | `envs/prod/*`: charts, resources, network, schedules |
| the consumer's contract (`contract_columns.py`, `views.py`), `tools/` | `hack/` (backups, keys, warehouse), `docs/runbooks/bootstrap-cyfronet.md` |
| `images.ingest` in `envs/prod/orchestration/values.yaml`: which code runs | |
| `docs/runbooks/ingestion-pipeline.md`, `backfill.md`, `ml-extraction.md` | the collector (`docs/runbooks/mlclient.md`) |

## Try a change on the real system, without merging

```bash
hack/try-ingest.sh run-nightly                         # your checkout, real data, real S3
hack/try-ingest.sh apply-views
```

Not beside the scheduled nightly: both take the same lock. For a run of hours add `--detach`: it goes
on when your terminal is gone (`status`, `follow`, `remove`).

**To deploy it:** merge the change, wait for the workflow "ingest-image" on `main`, copy the
digest from its log into `images.ingest` (the nightly and the maintenance) or `images.ingestSitesonar`
(Site Sonar), and merge that. Every change under `ingest/` needs this, not only new packages; until then
the old code runs. `hack/check-ingest-pin.sh` says whether a pinned image is behind `ingest/`, and `lint`
on `main` shows that as a warning.

**Until 10 January 2027 `images.ingest` stays on the image built from commit 1a12b33, on purpose:** the
first deletions go through with the code that has run until then (`ingestHeldUntil` in the values).

**There is no starting over:** `landing` holds the last 14 days of jobs, the lake all of them.
`hack/reset-pipeline.sh` works on kind only. Tables that were dropped can be brought back for 30 days
(`docs/runbooks/backfill.md`, section 5).

**A file of the lake deleted or written over, or a table that is wrong since yesterday,** can be
brought back for 14 days: `hack/lake-restore.sh look`, then `docs/runbooks/lake-versioning.md`.

Locally: `pytest ingest/tests` (a simulated collector and a lake on disk, no cluster),
`make lint` for the charts, `make kind-up-no-s3` for the rest on one machine (without a
lake: the images of its S3 stand-in are gone upstream).

## Look at the data

```bash
hack/trino.sh "SELECT count(*) FROM lake.alice.site_names"
hack/trino.sh --source my-study --output-format tsv --file question.sql
```

It asks Trino from your own machine, through `kubectl port-forward` (it needs `uv`; `--help` says the rest). Do not start
Trino's client in its pod: its memory comes on top of the server's in the same container, and on 1 January 2027 Trino was
killed for memory twice that way. Ask one large question at a time, and a day or a range of `job_id` at a time. Nothing
large from 02:00 to 03:30 UTC (the nightly load and its check), nor on Sundays from 12:00 UTC until the maintenance has
ended.

`landing.public.*` is the live database (read-only), `lake.alice.*` what the ingest wrote,
`lake.contract.*` the views consumers read. One query can compare them:

```sql
SELECT count(*) FROM landing.public.job_info p LEFT JOIN lake.alice.job_info l
  ON l.job_id = p.job_id WHERE l.job_id IS NULL;
```

Judge a run by such a comparison, not by its exit code. What each step did, how long it took and what it counted
stands in `landing.pipeline_runs` (`docs/runbooks/ingestion-pipeline.md`, 9), and where its time went in its trace (10). Rows written while a run is under
way are loaded by the next one. A pod of your own reaches the databases, Lakekeeper and
Trino only with the label `datalake.agh.edu.pl/lake-client: "true"`, in one of our three
namespaces.

**For readers:** `lake.contract.days_ready` says which day of which table is ready (`docs/data/days_ready.sql`, made
by hand), and `docs/data/faults.yaml` what is wrong with the data. A reload or a repair gets its line there first.

## Community practice first

Before you design or build anything of our own (a script, a mechanism, a convention), find out how the community
solves it: the project's own documentation and decision records, then established tools, then comparable projects.

- In this order: a feature of what already runs here; an established tool; the usual pattern; something of our own.
- Something of our own needs a reason that was measured or can be cited. Write it, with the link, into the pull request.
- If two ways are equally good, the ordinary one wins.
- "Not possible here" in a document is a claim with a date: check it again before you build on it.
- What works stays until the established way has been tried here and is better.

## Rules that are easy to break

- **Retention deletes only what the lake holds with the same content.** Whatever makes the
  comparison looser can lose data for good.
- Every S3 client needs `AWS_REQUEST_CHECKSUM_CALCULATION=when_required`: Cyfronet's S3
  refuses the checksums newer SDKs add. There are no temporary keys (STS).
- Small writes to S3 take 60 ms each: few large commits, not many small ones.
- Test with the client that will really be used. A login setting that worked in `psql`
  stopped the collector for twelve minutes.

## Known, and left for you

- **Site Sonar loads every night** (`sitesonar.py`, runbook 5e). It reads only the fields of `sitesonar_fields.py` and
  has an image of its own (`images.ingestSitesonar`): a change of its code runs once that is pinned anew. The years
  before 24 December 2026 (30 GB packed) and a view for consumers are not there.
- `ingest.allowUnseenFields` is on while rare JDL fields have not appeared yet. Off again
  when the nightly's log names none (`bootstrap-cyfronet.md`, 8.7).
- **Job details no longer lag** (until 2026-12-23 they did, by hours). A program of our own asks CERN for them:
  `docs/runbooks/job-details-fetcher.md`. Of the 749,092 jobs whose last event was 2 to 26 hours old on 2026-12-24,
  100.00% had their description and 99.90% their trace. Rows loaded before that may still lack details.
- A job that is DONE, removed by retention and then resubmitted keeps DONE.
- **Memory of the nightly:** 1.6 GiB in an ordinary night, 3.2 with 14 days in `landing`, 3.7 after a failover, of 12
  (measured 2026-12-26 to 28). Until the partitions of `mon_jdls_parsed` had 200,000 job ids instead of 500,000, replacing
  rows in one that Trino had compacted took up to 7.1.
- The lock that keeps two runs apart lives in PostgreSQL. If the database fails over during
  a nightly, the new primary does not know it: do not start another run by hand then.
- A nightly and Trino's compaction that commit to the same table at the same moment: one of
  them fails with a conflict. The nightly goes on where it stopped the next time it runs.
- `tools/extract_training_data.py` reads this lake from a pod, not yet from outside.
- More data is coming, up to five times generation 1: `docs/capacity/` says what fills up
  first (`landing`'s disk) and what to do then. Speed is not a problem.

## When development ends

The owner decides when the rest of V2's data counts; the four tables above already do. Still to be had:

- have an alert reach a person;
- have a copy of the lake that the cluster's own S3 key cannot delete;
- have the databases go on by themselves when S3 refuses their backups;
- give consumers a way to read that holds **no key of our S3 group**: every such key can do everything in every bucket.
