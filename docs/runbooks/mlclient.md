# Collecting the job data from CERN: what is where

Three programs write what CERN knows about the jobs into the database `landing`: **MLClient** (that a job exists), the **job details fetcher** (its description, status and trace), and, beside MLClient until it has shown that it misses nothing, the **new collector**. Since 2026-12-25 they live in a repository of their own.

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

- **A setting:** `cern-jobs-collector` in `envs/prod/orchestration/values.yaml`. What is not known there does not render. MLClient, the fetcher and the new collector each have a twin in `envs/prod/storage/values.yaml`: switch both in one change.
- **Another version of the chart:** the number in `envs/prod/orchestration/Chart.yaml`, then `helm dependency update envs/prod/orchestration`, and commit `Chart.lock`. An exact version, never a range. If the package cannot be fetched without a login, **nothing of the orchestration tier renders**, the nightly included: `make chart-public VERSION=...` in cern-jobs-collector says so beforehand.
- **Another image:** `cern-jobs-collector.image`. It restarts MLClient and the fetcher.

## The new collector

Beside MLClient since 25 December 2026, from the chart like the other two programs; nothing of it is applied by hand. It has two pods, always, and writes two tables of its own in `mon_data`, which it makes itself, and since 27 December `job_info`:

| Table | |
|---|---|
| `job_status_changes` | every change of status of every job, kept for 7 days (`KEEP_DAYS`) |
| `job_counts`, since chart 0.3.0 | CERN's own counts of jobs by site, a set every two minutes: running, waiting, and how many started, ended or failed. Views by hour, day and set. **Never deleted,** because CERN keeps these numbers for some hours only: about 12 MB a day. Off with `COUNTS: "off"` in `cern-jobs-collector.collector.settings` |
| `job_info`, since chart 0.6.0 | a row for every job that has started or ended on a machine, also those that MLClient never hears of (83% of the jobs under a minute). `last_update` is the last change of its status; `site` is that of its last run, NULL until its trace is read. Off with `JOB_INFO: "off"` in the same place. What changes for whoever reads the table: [decision 10 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0010-the-new-collector-writes-job-info.md) |

What the counts mean is in the comments on the table's columns, and in [decision 7 there](https://github.com/agh-alice/cern-jobs-collector/blob/main/docs/decisions/0007-cerns-counts-of-jobs.md). As CSV: `make counts` in cern-jobs-collector, for example with `SITE='*' RESOLUTION=1h`.

**Another version of it** is another chart version and the digest of its image, `cern-jobs-collector.collector.image`, together. Its pods are replaced one after the other, and the one that is left hears everything meanwhile. MLClient and the fetcher have an image of their own and are not restarted. Look at it afterwards: `make status NAMESPACE=datalake-orchestration KUBECONFIG=<yours>` in cern-jobs-collector.

**The way back:** revert the change. To an older version: its pods are replaced again, `job_counts` stays as it is and gets no new rows. Without it altogether: Argo CD deletes the Deployment, and both tables stay; `job_status_changes` loses its old days only while the programs run. MLClient and the fetcher do not notice.
