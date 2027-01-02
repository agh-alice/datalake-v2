# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 8bb25f15839fec05ebd360be7ff061753c79e2dc
helm template datalake-orchestration . --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
