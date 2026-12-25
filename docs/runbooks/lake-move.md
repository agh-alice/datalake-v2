# Moving the lake into another bucket

For 28 December 2026: from the bucket `alice-datalake-v2-lake` (warehouse `default`) to `alice-datalake-v2-lake-b`
(warehouse `lake-b`), which can be locked later. Object lock can only be given to a bucket when it is made, and neither
Lakekeeper nor Iceberg can move a warehouse: the catalog refuses another bucket, and every metadata file names the bucket
in full. So the lake is loaded once more from `landing`.

**The new lake is filled first, while the old one goes on serving. Merging the pull request is only the switch.** That
works because the scripts take bucket and warehouse from the checkout they are started from.

| | Reads (Trino) | Nightly | Way back |
|---|---|---|---|
| before | old | old | |
| steps 1 to 4, about 2 hours | old | old | delete the new bucket, or leave it |
| step 5, merging | `lake` away for MINUTES_TRINO, `contract` for MINUTES_VIEWS | new | revert the merge |
| after | new | new | revert, without loss until the nightly of **11 January 2027** |

## Before you begin

- The nightly of 02:00 has ended well, and whoever owns the ingest says so.
- The ingest's new image (`images.ingest`) is merged **and that nightly ran with it**: the width of the partitions counts
  only when a table is made.
- `run-retention` has not deleted anything that matters: the first jobs leave `landing` on 6 January.
- A checkout of the pull request's branch, up to date with `main`; `kubectl` on the cluster:

  ```bash
  git fetch && git switch feat/lake-b && git merge origin/main
  yq '.global.lake | [.bucket, .warehouse]' envs/prod/compute/values.yaml      # alice-datalake-v2-lake-b, lake-b
  kubectl config current-context
  ```

**Every script below prints the bucket it works on. If that is not `alice-datalake-v2-lake-b`, stop.**

## 1. The bucket

```bash
hack/lake-versioning.sh create
```

- Check: `made alice-datalake-v2-lake-b: object lock possible, no default retention`, versioning `Enabled`, both rules, `OK`.
- It refuses a bucket that exists. If it failed half-way, delete the bucket (it holds a README at most) and repeat.
- Back: delete it. Nothing in it is locked.

## 2. The warehouse

```bash
hack/lake-warehouse.sh ensure
hack/lake-warehouse.sh verify
```

- Check: `warehouse 'lake-b' created at s3://alice-datalake-v2-lake-b/warehouse`; `verify` ends with `OK`.
- Back: none needed. Nothing uses it yet.

## 3. The load

```bash
hack/try-ingest.sh --detach run-nightly
hack/try-ingest.sh status
hack/try-ingest.sh follow <name>          # may be stopped with Ctrl-C and started again; the load goes on
```

It runs in the cluster by itself. The first lines name the bucket and the warehouse.

- Time: about 1.8 hours for 4.4 million jobs, reckoned from the 25th (2.0 million in 52 minutes). LOAD_MEASURED
- **`landing` meanwhile:** LANDING_TRANSACTIONS
- **Another run at the same time** cannot do harm: a session lock in `landing` lets one run in, and the other one stops at
  once with `another nightly or retention is running on this landing database`. They share nothing else: the note of how
  far a run has read lies in the bucket, one for each lake, and there are no temporary tables. So if the load is still
  running at 02:00, that night's nightly fails (an alert says so) and the old lake is a day older. The next one catches up.
- It ends with an error, or its machine goes away: start it again. It goes on after the last slice that was loaded.
- When it has ended: `hack/try-ingest.sh remove <name>`.

## 4. Compare, and close the gap

What arrived in `landing` during the load is not in the new lake yet. A second run brings it and takes minutes. Do it
directly before the merge:

```bash
hack/try-ingest.sh run-nightly
hack/lake-warehouse.sh compare default
```

- Check, for each of `job_info`, `trace`, `mon_jdls_parsed`: `missing 0`, `twice 0`, and the same checksum on both sides
  of the arrow. Then `OK`. `jobs only here` are those that came since 02:00.
- The new lake is then as old as this second run, minutes, while the old one has been standing still since 02:00. Nobody
  sees older data after the switch than before it. What arrives from then on comes with the next nightly.
- Anything missing or twice: do not merge. Readers still have the old lake.

## 5. The switch

Merge the pull request. Argo CD takes it over within minutes (6 at most on the 25th).

```bash
kubectl -n datalake-compute rollout status deployment/trino-coordinator --timeout=15m
hack/lake-warehouse.sh verify --trino
hack/try-ingest.sh apply-views
```

- Check: `verify --trino` says that Trino reads the table; `apply-views` ends without an error.
- What does not answer: MEASURED_OUTAGE
- Back: revert the merge. Trino and the nightly are on the old lake again, whose views are still there. The next nightly
  loads what it has missed.

## 6. Compare with `landing`

In Trino (`AGENTS.md`, "Look at the data"):

```sql
-- every job that has been quiet for an hour, in the lake, with the same status
SELECT count(*) AS jobs, count_if(l.job_id IS NULL) AS missing, count_if(l.status IS DISTINCT FROM p.status AND l.job_id IS NOT NULL) AS other_status
FROM landing.public.job_info p LEFT JOIN lake.alice.job_info l ON l.job_id = p.job_id
WHERE p.last_update < localtimestamp - INTERVAL '1' HOUR;
-- none twice
SELECT count(*) AS rows, count(DISTINCT job_id) AS jobs FROM lake.alice.job_info;
SELECT count(*) FROM lake.contract.job_info;
```

- Check: `missing` 0 for jobs older than the second run; `rows` = `jobs`; the view answers.

**The next morning:** the nightly of 02:00 ran on the new lake, all four steps. The pipeline's agent has a script that
judges it (missing and double jobs against `landing`, time, memory): `tools/nightly.sh <workflow>` in its own directory.

## Afterwards

- The old bucket and the warehouse `default` stay untouched until **11 January**, as the way back. Until then a rotation of
  the S3 key has to reach both warehouses: Lakekeeper keeps a copy of the key for each. `hack/lake-warehouse.sh rotate-keys`
  does the one of this checkout; for the old one, from a checkout before the merge.
- Why 11 January: a job leaves `landing` 14 days after its last event. The old lake has everything up to 28 December,
  02:00. The nightly of 11 January is the first one that can delete a job the old lake has never seen.
- Removing them is a decision of its own, by the owner: the warehouse first (`docs/runbooks/bootstrap-cyfronet.md`, 8.2,
  step 5), then the bucket.
- Locking the new bucket is another decision, not part of this.

## Rehearsed

REHEARSAL
