# Collecting the job data from CERN: what is where

Three programs write what CERN knows about the jobs into the database `landing`: **MLClient** (that a job exists), the **job details fetcher** (its description, status and trace), and, as a trial, the **new collector**. Since 2026-12-25 they live in a repository of their own.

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

## Taking over the trial of the new collector

A Deployment `jobs-collector` runs since 2026-12-25, applied by hand (label `trial-of`). It becomes the chart's without a gap, because it keeps its name and its selector `app: jobs-collector`:

1. An image that contains the program: `cern-jobs-collector.collector.image`, with `repository: ghcr.io/agh-alice/cern-jobs-collector` and the digest of its release. Set there, it does not touch the other two programs.
2. In the same change `cern-jobs-collector.collector.enabled: true`, and `collector.enabled: true` in `envs/prod/storage/values.yaml`.
3. Argo CD takes the Deployment over and replaces its pods one after the other; one is always there (`maxUnavailable: 0`). It first takes over the fields that `kubectl apply` has set and then removes those that the chart does not have ([client-side apply migration](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/), on by default). See that it did: this has to print `tmp` alone,

   ```bash
   kubectl -n datalake-orchestration get deployment jobs-collector -o jsonpath='{.spec.template.spec.volumes[*].name}{"\n"}'
   ```

   and `make status` has to show both pods.
4. Only then remove what is left of the trial: `kubectl -n datalake-storage delete networkpolicy landing-from-jobs-collector` and `kubectl -n datalake-orchestration delete configmap jobs-collector-classes`. While a pod still has the ConfigMap as a volume it could not start again without it.

What differs in the pods, and so restarts them once:

| | Trial | Chart |
|---|---|---|
| Classes | from the ConfigMap `jobs-collector-classes` | in the image |
| `SILENCE_SECONDS` | 60 | 30 |
| Java heap | 768 MiB | 70% of the memory limit: 717 MiB |
| CPU limit | 2 | none |
| Where it may write | `/run/collector`, 50 MiB | `/tmp`, 64 MiB |
| Probes | alive every 20 s, from 30 s on; ready every 5 s | every 30 s, from 60 s on; every 10 s |
| Label `trial-of`, annotation `classes` | yes | no |

The same: name, selector, two pods, the user, the rights, never on the nodes of the databases, the other settings, requests and memory limit. To keep a value of the trial, set it under `cern-jobs-collector.collector`.
