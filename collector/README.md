# Moved

The job details fetcher and everything else that collects job data from CERN is in **[agh-alice/cern-jobs-collector](https://github.com/agh-alice/cern-jobs-collector)** since 2026-12-25: source, tests, image, Helm chart, runbooks. Change it there.

What is here stays only because the image that runs, `ghcr.io/agh-alice/datalake-v2-collector`, was built from it. Once `cern-jobs-collector.image` in `envs/prod/orchestration/values.yaml` names an image of the new repository, this directory goes, together with the workflows `collector-image` and `collector-tests`.
