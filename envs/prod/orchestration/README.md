# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout c37188c83fdba027f325a16e287fd412def40e89
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
