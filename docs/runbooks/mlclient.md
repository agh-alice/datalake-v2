# Collecting the job data from CERN: what is where

Two programs write what CERN knows about the jobs into the database `landing`: the **new collector** (that a job exists, and every change of its status) and the **job details fetcher** (its description, status and trace). **MLClient**, the inherited collector, **is switched off** ([below](#mlclient-is-off)). Since 2026-12-25 they live in a repository of their own.

**At night:**

| It is about | Look in |
|---|---|
| what a program does, why it stopped, an alert `JobDetails...`, `GridCertificate...`, `JobsCollector...` | [cern-jobs-collector](https://github.com/agh-alice/cern-jobs-collector), its [runbooks](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/operations/README.md). The sections that alerts name have the same numbers there |
| code, image, Helm chart, alerts of the programs | cern-jobs-collector |
| which version runs, names, limits, resources | here: `cern-jobs-collector` in `envs/prod/orchestration/values.yaml`, the version in `Chart.yaml` beside it |
| the two Secrets | here: `envs/prod/orchestration/templates/collection-secrets.yaml`; their content in the namespace `eso-secret-source-datalake` |
| the database, its user, who may connect, the alerts `Landing...` | here: `envs/prod/storage` |

```bash
git clone https://github.com/agh-alice/cern-jobs-collector.git && cd cern-jobs-collector
make status NAMESPACE=datalake-orchestration KUBECONFIG=<yours>                 # does it work?
make verify NAMESPACE=datalake-orchestration KUBECONFIG=<yours>                 # are the jobs complete?
make fetcher-stop NAMESPACE=datalake-orchestration KUBECONFIG=<yours> CONFIRM=yes   # CERN asks us to stop
```

`make` alone lists the rest. What is only true of our installation, such as the run beside V1, the stages of the fetcher and how the database's user gets its password, stands there under "In datalake-v2": [MLClient](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/operations/mlclient.md), [fetcher](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/operations/job-details-fetcher.md).

## Changing something here

- **A setting:** `cern-jobs-collector` in `envs/prod/orchestration/values.yaml`. What is not known there does not render. MLClient, the fetcher and the new collector each have a twin in `envs/prod/storage/values.yaml` (`mlclient.running`, `fetcher.enabled`, `collector.enabled`): switch both in one change. `mlclient.enabled` there is not one of them: it is the database's user, and stays on.
- **Another version of the chart:** the number in `envs/prod/orchestration/Chart.yaml`, then `helm dependency update envs/prod/orchestration`, and commit `Chart.lock`. An exact version, never a range. If the package cannot be fetched without a login, **nothing of the orchestration tier renders**, the nightly included: `make chart-public VERSION=...` in cern-jobs-collector says so beforehand.
- **Another image:** `cern-jobs-collector.image`. It restarts the fetcher, and MLClient where it runs.

## The new collector

Running since 25 December 2026, from the chart like the fetcher; nothing of it is applied by hand. It has two pods, always, and writes two tables of its own in `mon_data`, which it makes itself, and since 27 December `job_info`, from which the fetcher takes its work:

| Table | |
|---|---|
| `job_status_changes` | every change of status of every job, kept for 7 days (`KEEP_DAYS`) |
| `job_counts`, since chart 0.3.0 | CERN's own counts of jobs by site, a set every two minutes: running, waiting, and how many started, ended or failed. Views by hour, day and set. **Never deleted,** because CERN keeps these numbers for some hours only: about 12 MB a day. Off with `COUNTS: "off"` in `cern-jobs-collector.collector.settings` |
| `job_info`, since chart 0.6.0 | a row for every job that has started or ended on a machine, also those that MLClient never hears of (83% of the jobs under a minute). `last_update` is the last change of its status; `site` is that of its last run, NULL until its trace is read. `JOB_INFO: "off"` in the same place is possible only while MLClient runs: without a writer the chart refuses the fetcher. What changes for whoever reads the table: [decision 10 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0010-the-new-collector-writes-job-info.md) |

What the counts mean is in the comments on the table's columns, and in [decision 7 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0007-cerns-counts-of-jobs.md). As CSV: `make counts` in cern-jobs-collector, for example with `SITE='*' RESOLUTION=1h`.

**Another version of it** is another chart version and the digest of its image, `cern-jobs-collector.collector.image`, together. Its pods are replaced one after the other, and the one that is left hears everything meanwhile. The fetcher has an image of its own and is not restarted. Look at it afterwards: `make status NAMESPACE=datalake-orchestration KUBECONFIG=<yours>` in cern-jobs-collector.

**The way back:** revert the change. To an older version: its pods are replaced again, `job_counts` stays as it is and gets no new rows; a version before 0.6.0 does not write `job_info`, so MLClient has to be back first. Without the new collector altogether: MLClient first, too, or the fetcher has no work. Argo CD then deletes the Deployment, and its two tables stay; `job_status_changes` loses its old days only while the programs run.

## MLClient is off

Switched off by the change of 27 December 2026 that added this section (`git log` of this file says when it was merged). The new collector has written `job_info` since 27 December 2026, 10:09 UTC, beside MLClient at first: 23,829 of 23,829 jobs when it was checked on the real tables.

| | |
|---|---|
| gone | Deployment `mlclient`; its daily restart (CronJob `mlclient-restarter` with its ServiceAccount, Role and RoleBinding); ConfigMaps `mlclient-jdbc` and `mlclient-watch`; its way into the database; the alert `LandingWritesStalled` and its metric `cnpg_landing_collector_jobs_heard_of` |
| stays, although it bears the name | the certificate: Secret `mlclient-grid` and the watch `mlclient-cert-exporter` (the fetcher uses it). The database's user: Secret `landing-mon-user` in both namespaces and `mlclient.enabled: true` in `envs/prod/storage/values.yaml` (the fetcher and the new collector log in as it). The name of this page |
| changed | the fetcher leaves a job that is seen to run alone for an hour (`RUNNING_ASK_SECONDS`): no report of MLClient's says any more that it is alive |
| watches in its place | the new collector's `JobsCollectorGone`, `JobsCollectorDeaf`, `JobsCollectorBehind` and `JobsCollectorJobInfo`; `LandingFetchesStalled` still watches that details arrive |

**Do not switch `mlclient.enabled` off in the storage chart.** The user's password would go back to that of `landing-app`, and the fetcher and the new collector could not log in.

**What is not there any more** ([decision 10](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0010-the-new-collector-writes-job-info.md)): the CPU use of each job over time (`monitor_s_*`), and a `last_update` that moves while a job runs. The tables that only MLClient wrote get no new rows, and nobody empties them any more: see below.

### What MLClient leaves in the database

Nineteen tables of MonALISA's library, 2.1 GB on 27 December 2026, nearly all of it in four: `monitor_s_3hour` and `monitor_s_10hour`, each with its `_backup_rrd`. Neither the ingest nor the views nor a tool of ours reads them. MLClient rotated them itself, some hours each; without it they stay as they are and do not grow.

**Dropping them is a deletion, and the owner's to allow.** Not while MLClient runs. In `mon_data` on the primary of `landing`, as `mon_user`:

```sql
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS
  monitor_s_3hour, monitor_s_3hour_backup_rrd, monitor_s_10hour, monitor_s_10hour_backup_rrd,
  monitor_s_e_3hour, monitor_s_e_3hour_backup_rrd, monitor_ids, monitor_n_conf, monitor_tables, monitor_tables_onlinetime,
  abping, abping_aliases, abping_aliases_extra, action_states, ban_farm, ban_ip, colors, hidden_sites, saved_bprevdata;
COMMIT;
```

It names each table and has no `CASCADE`: if something hangs on one of them after all, it fails and nothing is dropped. The space is free at once. `job_info`, `mon_jdls`, `trace`, `site_names`, `job_status_changes` and `job_counts` are not MLClient's and are not in the list.

For the way back nothing of this is needed: the library makes its tables anew when it starts, empty. What was in them is gone.

### The way back

MLClient beside the new collector, as it was. One commit; nothing in the database has to be converted.

1. Revert the merge of the change that switched it off. Or by hand, all in one commit:
   - `cern-jobs-collector.mlclient.enabled: true` in `envs/prod/orchestration/values.yaml`
   - `mlclient.running: true` in `envs/prod/storage/values.yaml`
   - the test that names the state, `test_production_has_it_off_and_keeps_its_user` in `hack/tests/test_mlclient.py`
2. `make lint`, pull request, merge. The fetcher's pod is made anew and asks about running jobs as before. The two charts sync one by one: until the database lets MLClient's pod in, its first step, `schema`, fails and is tried again.
3. Look: the pod `mlclient` runs, rows arrive in `monitor_s_*`, and `make status` in cern-jobs-collector.

While the new collector writes `job_info` as well (`JOB_INFO: "on"`), **a hung MLClient may go unnoticed**: its watch sees the other's rows and does not restart it, and `LandingWritesStalled` counts both (whether the new collector alone stays below its threshold has not been measured). Look at `monitor_s_*`. With `JOB_INFO: "off"` MLClient writes `job_info` alone again, watch and alert work as before, and the jobs it never hears of get no row.

MLClient as V1 runs it, with its own loops and without the fetcher, is what `values-mlclient.yaml` of both charts set (tested as `prod+mlclient`).
