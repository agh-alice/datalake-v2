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
| steps 1 to 5, about 2 hours | old | old | delete the new bucket, or leave it |
| step 6, merging | Trino away for seconds, `lake.contract` until its views are applied | new | revert the merge |
| after | new | new | revert, without loss **until 9 January 2027**: merged before the nightly of 10 January, 02:00 |

## Before you begin

- The nightly of 02:00 has ended well, and whoever owns the ingest says so.
- The collector's one-time repair of old traces (27 December) was through before 02:00 of the 28th, so that the old lake got
  it with its last load. If any of it ran later, go on, but the way back is then without loss only until 5 January
  ("Afterwards").
- **The ingest's new image is live** (pull request 78 and the new digest in `images.ingest`). With it the JDLs get partitions
  of 200,000 job ids instead of 500,000, and that counts only when a table is made: a lake made too early keeps the old width.
- `run-retention` has not deleted anything that matters: the first jobs leave `landing` on 6 January.
- A checkout of the pull request's branch, up to date with `main`; `kubectl` on the cluster:

  ```bash
  git fetch && git switch feat/lake-b && git pull && git merge origin/main && git push
  yq '.global.lake | [.bucket, .warehouse]' envs/prod/compute/values.yaml      # alice-datalake-v2-lake-b, lake-b
  kubectl get nodes -o name | head -2                    # node/alice-k8s-datalake-...
  kubectl describe node -l pool=avx2 | grep -A5 "Allocated resources"     # room for a second Trino pod: 2 CPU and 8Gi
  ```

- In that checkout (`hack/try-ingest.sh` lays its `ingest/src` over the image, so this is what will run):

  ```bash
  grep 'PARTITION_WIDTH =' ingest/src/alice_ingest/lake.py                        # "mon_jdls_parsed": 200_000
  yq '.ingest.allowUnseenFields' envs/prod/orchestration/values.yaml              # true, and it stays so during the move
  hack/check-ingest-pin.sh                                                        # the pinned image is built from this ingest code
  yq '.images.ingest' envs/prod/orchestration/values.yaml                         # the two are the same: it is live
  kubectl -n datalake-orchestration get cronworkflow ingest-nightly -o json | jq -r '.spec.workflowSpec.templates[] | select(.name=="run-nightly").container.image'
  ```

  All of them matter: with the code merged but the old image still pinned, the load would make the new width and the next
  nightly would go on with the old code. `allowUnseenFields` has to be on because a new lake has no column for a rare field
  until the first job brings it (`HardBins`, for one): without it `apply-views` ends with 2 and leaves the view as it is.

**Every script below prints the bucket it works on. If that is not `alice-datalake-v2-lake-b`, stop.**

> **Use no other script than those named here before the merge. `hack/reset-pipeline.sh` and `hack/run-ingest-once.sh` take
> the bucket from the running cluster, not from this checkout: until the merge that is the OLD lake. They refuse when the two
> differ, but do not lean on it.**

## 1. The bucket

```bash
hack/lake-versioning.sh create
```

- Check: `made alice-datalake-v2-lake-b: object lock possible, no default retention`, versioning `Enabled`, both rules, `OK`.
- It refuses a bucket that exists. If it failed half-way, the bucket has to go first (it holds a README at most), in
  Cyfronet's panel; then repeat.
- Back: delete it. Nothing in it is locked.

## 2. The warehouse

```bash
hack/lake-warehouse.sh ensure
hack/lake-warehouse.sh verify
```

- Check: `warehouse 'lake-b' created at s3://alice-datalake-v2-lake-b/warehouse`; `verify` ends with `OK`.
- Back: none needed. Nothing uses it yet.
- **If it fails:** the old lake is not touched, there is time. `verify` says the files were not deleted: section 8.2, step 5 of
  `bootstrap-cyfronet.md` (`legacyMd5`). Anything else: stop here and ask.

## 3. The load

```bash
hack/try-ingest.sh --detach run-nightly
hack/try-ingest.sh status
hack/try-ingest.sh follow <name>          # may be stopped with Ctrl-C and started again; the load goes on
```

It runs in the cluster by itself. The first lines name the bucket and the warehouse.

- **After the first slice of JDLs, some minutes in, look at the width.** Trino cannot show it, it still points to the old lake:

  ```bash
  hack/lake-warehouse.sh tables        # mon_jdls_parsed: partitions truncate(job_id, 200000); ...
  ```

  If it says another number, stop the load (`hack/try-ingest.sh remove <name>`) and begin again **in another place; delete
  nothing.** On this branch set `keyPrefix: warehouse-2` and `warehouse: lake-b-2` in `envs/prod/compute/values.yaml`,
  `S3_BUCKET: alice-datalake-v2-lake-b/warehouse-2` and `LAKEKEEPER_WAREHOUSE: lake-b-2` in `envs/prod/orchestration/values.yaml`,
  and `lake-b-2` in `tools/extract_training_data.py` and its test (`git grep -nw lake-b -- envs tools` shows all places). Correct
  the width, run `make lint`, commit, push, and go on with step 2. What was begun stays behind as a few MB and can go later.
- **It has to be through before 02:00 of the next night,** or it and the nightly stand in each other's way (below). With a
  start at about 03:00 there are some 20 hours in reserve.
- Time: about 1.8 hours for 4.4 million jobs, reckoned from the 25th (2.0 million in 52 minutes). The nightly itself is given 6.
- **`landing` meanwhile:** no transaction is open for the whole load, but one for as long as a slice of 50,000 JDLs is read
  and parsed: a session `idle in transaction`, 82 seconds in the rehearsal, about 77 on the real system. Meanwhile dead
  rows cannot be used again. Between two slices, while the lake is written, there is none (37 seconds in the rehearsal).
  So it goes in steps of a minute or two, about 90 of them, not in one of 1.8 hours. To look (0 rows are good):

  ```bash
  P=$(kubectl -n datalake-storage get cluster landing -o jsonpath='{.status.currentPrimary}')
  kubectl -n datalake-storage exec $P -c postgres -- psql -U postgres -d mon_data -c \
    "SELECT pid, state, now() - xact_start AS open_for, left(query, 60) FROM pg_stat_activity WHERE xact_start < now() - interval '5 minutes'"
  ```

  **It must not become longer than that.** `landing` ends a session that waits for 10 minutes inside a transaction, and the
  load would fail with it; here it waits for seconds at a time, between two portions of 5,000 rows. If something stands in
  this list, the slices are read by a bad plan (pull request 68, `fix: the JDLs are read by a plan for the whole slice`,
  cures that and has to be in the image). Stop the load
  (`hack/try-ingest.sh remove <name>`) and ask the ingest's owner.
- **Another run at the same time** cannot do harm: a session lock in `landing` lets one run in, and the other one stops at
  once with `another nightly or retention is running on this landing database`. They share nothing else: the note of how
  far a run has read lies in the bucket, one for each lake, and there are no temporary tables. So if the load is still
  running at 02:00, that night's nightly stops at once. With pull request 77 live it is tried twice more, after 5 and 10
  minutes, before it turns red; harmless. The old lake is then a day older, and the next nightly catches up.
- **If it fails,** or its machine goes away: `hack/try-ingest.sh status` shows the end of the log; `remove` it and start it
  again, it goes on after the last slice that was loaded. Not if it says `OOMKilled`: it would meet the same rows. Ask then.
- When it has ended: `hack/try-ingest.sh remove <name>`.

## 4. Compare, and close the gap

What arrived in `landing` during the load is not in the new lake yet. A second run brings it: what was written since the
load began and in the last million transactions before that, about 14 minutes' worth. A whole day's changes took the
nightly of the 25th 12 minutes, so reckon with less than that. Do it directly before the merge:

```bash
hack/try-ingest.sh run-nightly
hack/lake-warehouse.sh compare default
```

- Check, for each of `job_info`, `trace`, `mon_jdls_parsed`: `missing 0`, `twice 0`, and the same checksum on both sides
  of the arrow. Then `OK`. `jobs only here` are those that came since 02:00.
- The new lake is then as old as this second run, minutes, while the old one has been standing still since 02:00. Nobody
  sees older data after the switch than before it. What arrives from then on comes with the next nightly.
- **This compares which jobs are there, not what is in their rows.** That is the next step.
- **If the second run fails:** again; it goes on where it stopped. **If `compare` finds something missing or twice:** do not merge.
  Readers still have the old lake; there is time to find out why. If its pod is killed for memory, raise the limit in
  `hack/lake-warehouse.sh` (3Gi).

## 5. The contents: wait for the ingest's owner

**Whoever owns the ingest compares the contents of 6,000 jobs in the new lake with `landing`: status, traces, descriptions.
Do not merge before they say that it is right.** Tell them when step 4 is through. If much time goes by, repeat the second run of
step 4 directly before the merge.

One difference between the old and the new lake is expected, in the views: `HardBins` was always NULL in the old one's and has
values in the new one's (pull request 78).

## 6. The switch

Merge the pull request. Argo CD takes it over within minutes (6 at most on the 25th).

First see that BOTH charts have arrived, and that the Trino that runs is the new one:

```bash
# six lines, each with lake-b and alice-datalake-v2-lake-b/warehouse
kubectl -n datalake-orchestration get cronworkflow ingest-nightly ingest-maintenance -o json | jq -r '.items[] | .metadata.name as $w
  | .spec.workflowSpec.templates[] | select(.container) | [$w, .name, (.container.env[] | select(.name == "S3_BUCKET" or .name == "LAKEKEEPER_WAREHOUSE").value)] | join("  ")'
kubectl -n datalake-compute get configmap trino-catalog -o yaml | grep rest-catalog.warehouse     # lake-b
kubectl -n datalake-compute rollout status deployment/trino-coordinator --timeout=15m
# asked of Trino itself: s3://alice-datalake-v2-lake-b/warehouse. The map can be new while the old pod still answers
kubectl -n datalake-compute exec deploy/trino-coordinator -- trino --server http://trino.datalake-compute.svc:8080 \
  --execute 'SHOW CREATE TABLE lake.alice.job_info' 2>/dev/null | grep -o "s3://[^/]*/[^/']*"
```

Only then:

```bash
hack/try-ingest.sh apply-views          # asks Trino the same and refuses if it still serves the old lake
hack/lake-warehouse.sh verify --trino
```

- Check: `3 of 3 view(s) applied`; `verify --trino` says that Trino reads the table; both end with `OK` or exit 0.
- What does not answer, as measured in the rehearsal: Trino as a whole for about 6 seconds, when the new pod takes over (a
  query that is running then is lost); `lake.alice` about 11 seconds; `lake.contract` until `apply-views` is through, 49
  seconds by itself (the rehearsal had `verify` before it and lost 68; this order was not timed). The old Trino pod serves
  until the new one is ready, so the node needs room for both.
- Back: revert the merge. Trino and the nightly are on the old lake again, whose views are still there. The next nightly
  loads what it has missed.
- **If `apply-views` ends with 2 or fails twice: revert at once.** `lake.contract` is away for every reader until it works.
- **If only one of the charts has arrived after 15 minutes:** nothing is lost before 02:00, but do not leave it so overnight:
  the nightly and Trino would be on different lakes. Look at the Application on the hub, or revert.
- **If the new Trino pod stays `Pending`:** the old one goes on serving the old lake. Make room on its node, or revert.

## 7. Compare with `landing`

In Trino (`AGENTS.md`, "Look at the data"):

```sql
-- every job that has been quiet for an hour, in the lake, with the same status
SELECT count(*) AS jobs, count_if(l.job_id IS NULL) AS missing, count_if(l.status IS DISTINCT FROM p.status AND l.job_id IS NOT NULL) AS other_status, count_if(l.last_update < p.last_update) AS older_in_the_lake
FROM landing.public.job_info p LEFT JOIN lake.alice.job_info l ON l.job_id = p.job_id
WHERE p.last_update < localtimestamp - INTERVAL '1' HOUR;
-- none twice
SELECT 'job_info' AS t, count(*) AS rows, count(DISTINCT job_id) AS jobs FROM lake.alice.job_info
UNION ALL SELECT 'trace', count(*), count(DISTINCT job_id) FROM lake.alice.trace
UNION ALL SELECT 'mon_jdls_parsed', count(*), count(DISTINCT job_id) FROM lake.alice.mon_jdls_parsed;
-- the same for traces and descriptions, by the job's own quiet hour
SELECT count_if(l.job_id IS NULL) AS traces_missing FROM landing.public.trace p JOIN landing.public.job_info j ON j.job_id = p.job_id
LEFT JOIN lake.alice.trace l ON l.job_id = p.job_id WHERE j.last_update < localtimestamp - INTERVAL '1' HOUR;
SELECT count_if(l.job_id IS NULL) AS descriptions_missing FROM landing.public.mon_jdls p JOIN landing.public.job_info j ON j.job_id = p.job_id
LEFT JOIN lake.alice.mon_jdls_parsed l ON l.job_id = p.job_id WHERE j.last_update < localtimestamp - INTERVAL '1' HOUR;
-- all three views answer, each with as many rows as its table
SELECT (SELECT count(*) FROM lake.contract.job_info) AS job_info, (SELECT count(*) FROM lake.contract.trace) AS trace, (SELECT count(*) FROM lake.contract.mon_jdls_parsed) AS mon_jdls_parsed;
```

- Check: the missing and older ones are 0 if the second run began less than an hour ago; later they count what has come since
  and waits for the nightly (details of a job also arrive up to a day after its last event, so a few traces and descriptions may
  be on their way). `rows` = `jobs` for all three; the views have as many rows as the tables.
- **Not the three queries of `lake-versioning.md` before 08:00:** until then they ask about the load of the day before. After 08:00
  they are the right ones.
- **If something is missing or older that is more than an hour old:** one more `hack/try-ingest.sh run-nightly` and the same
  queries. Still so, or jobs twice: revert.

**The next morning:** the nightly of 02:00 ran on the new lake, all four steps. The pipeline's agent has a script that
judges it (missing and double jobs against `landing`, time, memory): `tools/nightly.sh <workflow>` in its own directory.

## Afterwards

- The old bucket and the warehouse `default` stay untouched as the way back, **without loss until 9 January**: a revert has to be
  merged before the nightly of 10 January, 02:00 UTC. As long as they are kept, a rotation of the S3 key has to reach both
  warehouses: Lakekeeper keeps a copy of the key for each. `hack/lake-warehouse.sh rotate-keys`
  does the one of this checkout; for the old one, from a checkout before the merge.
- Why 9 January: a job leaves `landing` when its last event and its trace's own time are 14 days old, and details may come up to
  24 hours after the last event. The old lake has what had come by 28 December, 02:00. So on 10 January a few jobs could go whose
  details it never got.
- Two conditions. The collector's repair of old traces was through before 28 December, 02:00. If any of it ran later, the last
  day is **5 January**, before the nightly of the 6th, the first that deletes anything: a trace that was repaired later is old by
  its own time, and the old lake has it as it was before. And no trace and no description stands in `landing` without its job,
  because those go by other rules (0 and 0 on 25 December):

  ```sql
  SELECT (SELECT count(*) FROM landing.public.trace t LEFT JOIN landing.public.job_info j ON j.job_id = t.job_id WHERE j.job_id IS NULL) AS traces,
         (SELECT count(*) FROM landing.public.mon_jdls d LEFT JOIN landing.public.job_info j ON j.job_id = d.job_id WHERE j.job_id IS NULL) AS descriptions;
  ```
- Removing them is a decision of its own, by the owner: the warehouse first (`docs/runbooks/bootstrap-cyfronet.md`, 8.2,
  step 5), then the bucket.
- Locking the new bucket is another decision, not part of this.

## Rehearsed

2026-12-25, word for word, on a `kind` cluster in namespaces of its own, with two trial buckets on the real S3. Production's
digests of PostgreSQL 19, Lakekeeper 0.15.3 and the ingest; CloudNativePG 1.31.0. 60,000 jobs with JDLs of 4 KB, and a small
collector that went on adding and changing jobs all the time.

| Step | Took | |
|---|---|---|
| 1. `create` | 10 s | a second `create` was refused |
| 2. `ensure`, `verify` | 10 s, 33 s | |
| 3. the load | 2 min 52 s | its follower had been killed in an earlier load of the same kind: the load went on, `status` and `follow` found it |
| a nightly on the old lake during the load | 21 s | failed with the message above, and its retention did not run |
| 4. second run, `compare` (which jobs are there) | 2 min 49 s, 21 s | the second run read everything again, because the whole database was younger than a million transactions |
| 6. Trino, `verify`, views | 45 s, 31 s, 49 s | in this order then, so the views were away for 68 s; the order above is shorter |
| 7. comparison | | `job_info` only: 0 missing, 0 twice, no other status |
| the next nightly on the new lake | 4 min 42 s | all four steps |
| the way back | 33 s | `landing` through Trino away for 1 s; 8 s after the roll-out the old lake and its view of `job_info` answered. Its next nightly (4 min 29 s) caught up: every job of the new one, none twice |

**Not rehearsed:** 4.4 million jobs, so the 1.8 hours stay an estimate. Trino was 476: production's 484 does not run on that
machine's processor. That 484 reads, writes and maintains tables in such a bucket was shown apart from this, the same day.
Argo CD was not part of it: the merge was a `kubectl apply` of the rendered charts. The ingest's new image with narrower
partitions did not exist yet. `tools/nightly.sh` was not run: it looks at the real cluster. Added afterwards and not rehearsed:
`hack/lake-warehouse.sh tables` (tried on the metadata files of the real tables), beginning again in another place, the checks
of both charts and of Trino before the views (tried on the real cluster, reading only), the refusals of the scripts (tested with
a stand-in for `kubectl`), and what to do when a step fails.
