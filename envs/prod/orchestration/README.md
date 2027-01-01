# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 13a9575080ee055b611fbc2e4186dab0bd970902
helm template datalake-orchestration . --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
