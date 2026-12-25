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

## The new collector, and what is left of its trial

It ran as a trial on 25 December 2026, applied by hand: from its own files first, since 07:00 UTC from the released chart 0.2.0. Since this change it is the chart's here, too.

**The takeover restarts nothing.** The Deployment, the Service, the budget and the network policy `jobs-collector` that were applied by hand have the same names and the same `spec` as those that are rendered here. Argo CD finds them and makes them its own: it first takes over the fields that `kubectl apply` has set ([client-side apply migration](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/), on by default), and only labels change. New are the ServiceMonitor and the alerts `JobsCollector...`.

The policy `landing` in `envs/prod/storage` lets it into the database from now on. The one of the trial does so until it is deleted, so it does not matter which of the two tiers is synced first.

**After the merge,** in this order:

1. Both pods are as old as before, and both hear:

   ```bash
   kubectl -n datalake-orchestration get pods -l app=jobs-collector
   make status NAMESPACE=datalake-orchestration KUBECONFIG=<yours>     # in cern-jobs-collector
   ```

2. The database lets it in by the rule here. Only then remove what is left of the trial:

   ```bash
   kubectl -n datalake-storage get networkpolicy landing -o yaml | grep 'app: jobs-collector'
   kubectl -n datalake-storage delete networkpolicy landing-from-jobs-collector
   kubectl -n datalake-orchestration label deployment jobs-collector trial-of-
   ```

3. `make status` once more: without its own policy it still writes.

**The way back:** revert the change. Argo CD then deletes the Deployment, and nothing hears for the new table any more; `job_status_changes` stays, and the programs drop its old days only while they run. MLClient and the fetcher do not notice.
