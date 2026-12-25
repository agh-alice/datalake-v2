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

It ran as a trial from 2026-12-25 on, applied by hand, and is the chart's since this change. The Deployment kept its name and its selector `app: jobs-collector`, so Argo CD takes it over without a gap.

- **If the trial ran the released image with the chart's own template, nothing restarts:** the `spec` of the Deployment, the Service, the budget and the network policy is the same as here. Otherwise the pods are replaced one after the other; one is always there (`maxUnavailable: 0`).
- Argo CD first takes over the fields that `kubectl apply` has set and then removes those that the chart does not have ([client-side apply migration](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/), on by default).
- The policy `landing` in `envs/prod/storage` lets it in from now on. The one of the trial does so until it is deleted, so it does not matter which of the two tiers is synced first.

**After the merge,** in this order:

1. This has to print `tmp` alone:

   ```bash
   kubectl -n datalake-orchestration get deployment jobs-collector -o jsonpath='{.spec.template.spec.volumes[*].name}{"\n"}'
   ```

2. `make status` in cern-jobs-collector shows both pods, and both hear.
3. Only then remove what is left of the trial. A pod that still had the ConfigMap as a volume could not start again without it.

   ```bash
   kubectl -n datalake-orchestration delete configmap jobs-collector-classes
   kubectl -n datalake-orchestration label deployment jobs-collector trial-of-
   kubectl -n datalake-storage delete networkpolicy landing-from-jobs-collector
   ```

4. `make status` once more: without its own policy it still reaches the database.

**The way back:** revert the change. Argo CD then deletes the Deployment, and nothing hears for the new table any more; `job_status_changes` stays. MLClient and the fetcher do not notice.
