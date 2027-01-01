# Collecting the job data from CERN: what is where

Two programs write what CERN knows about the jobs into the database `landing`: the **new collector** (that a job exists, and every change of its status) and the **job details fetcher** (its description, status and trace, and from the trace how its CPU, memory and disk use went). **MLClient**, the inherited collector, **is switched off** ([below](#mlclient-is-off)). Since 2026-12-25 they live in a repository of their own.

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
| `job_status_changes` | every change of status of every job, kept for 14 days (`KEEP_DAYS`), some 0.5 GB each. A day goes as a whole, by the time of the change, once its end is 14 days ago, **whether the lake has it or not** |
| `job_counts`, since chart 0.3.0 | CERN's own counts of jobs by site, a set every two minutes: running, waiting, and how many started, ended or failed. Views by hour, day and set. **Never deleted,** because CERN keeps these numbers for some hours only: about 12 MB a day. Off with `COUNTS: "off"` in `cern-jobs-collector.collector.settings` |
| `job_info`, since chart 0.6.0 | a row for every job that has started or ended on a machine, also those that MLClient never hears of (83% of the jobs under a minute). `last_update` is the last change of its status; `site` is that of its last run, NULL until its trace is read. `JOB_INFO: "off"` in the same place is possible only while MLClient runs: without a writer the chart refuses the fetcher. What changes for whoever reads the table: [decision 10 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0010-the-new-collector-writes-job-info.md) **Since chart 0.8.0 the fetcher also writes there what CERN's queue says with the status:** `resubmissions` (how often the job was put back), `error_code`, `priority`, `price`; NULL in rows whose status was not written since |

The fetcher writes `mon_jdls`, `trace` and, since chart 0.7.0, **`trace_usage`: how each job's use of CPU, memory and disk went,** a row with every row of `trace`, lists with a value for each line that CERN's job agent writes every 10 minutes; empty lists where a trace has none. Some 0.6 GB a day. The units are in the comments on its columns; what `core_seconds` is and why `trace.walltime` is not the run time: [decision 11 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0011-the-course-of-cpu-memory-and-disk.md). **Since chart 0.7.2 with the peak of memory and disk,** `rss_max_mb`, `virtual_max_mb`, `disk_max_mb`: CERN measures every 30 seconds and writes every 10 minutes, so `trace.maxrss` and `maxvirt`, the greatest of the lines, are more than 10% below the peak for one job in four. NULL in the rows from before. Off with `cern-jobs-collector.fetcher.usage: false`. Its rows are never deleted by the fetcher, as the lake would not hear of it; they leave with their job, by the nightly's retention.

**Since chart 0.9.0 also `trace_text`: the text of each trace,** without the lines that `trace_usage` has, masked of what gives access to something, searched once more, and packed with a dictionary from `trace_text_dictionary`; what is left out and why: [decision 13 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0013-the-text-of-the-traces.md). **Without a dictionary no text is written:** it is made by hand, `make trace-text-dictionary` there (`DRY=1` tries it and writes nothing), never changed and never removed. `text withheld: KIND` and `text not kept: could not be made` stand for a text that is not kept. One text to read: `make trace-text JOB=`; it holds names and paths. Off with `cern-jobs-collector.fetcher.text: false`.

**Since chart 0.10.0 the fetcher tells where the time of a question goes:** a path (a trace of OpenTelemetry) for each question to CERN, each write and each look at the database, in Grafana under Tempo, service `job-details-fetcher`, kept for 72 hours: every one with an error, every slow one, a share of the rest. All about one job: `{ span.alice.job.id = 1234567890 || span.alice.job.ids = 1234567890 }`. No text, name or path of a user is in it. Rates and times of every span, also of those not kept: `traces.span.metrics.calls` and `traces.span.metrics.duration_bucket`. Off by taking the endpoint out of the values.

**Since chart 0.11.0 the collectors, too:** service `jobs-collector`, a path for each batch of changes and for each rare thing: another proxy asked for after a silence, what was written again after a break of the database, a gap, changes lost, dropped or refused, a write that failed. All of them are kept for 72 hours. And two metrics say where the time of a change goes: `jobs_collector_change_to_heard_seconds` (CERN and the way to us) and `jobs_collector_heard_to_row_seconds` (ours).

**And the traces of killed jobs:** CERN can kill whole master jobs at once, and their traces stop without an end. Such a trace is taken at the last of five tries, more than an hour later, if the job's status is a final one, and ended at its last line. The row is told by `savingtimestamp <= 0 OR laststatuschangetimestamp < finaltimestamp`, which no other row fits. `job_status_changes` has no KILLED: CERN's stream does not send it.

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

### What MLClient left in the database

Nineteen tables of MonALISA's library (`monitor_*`, `abping*` and others), which nothing of ours reads. **Dropped on 27 December 2026, 12:34 UTC, on the owner's word:** 2.4 GB. For the way back nothing of this is needed: the library makes its tables anew when it starts, empty. It rotated them itself within hours, so no history has gone with them.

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
