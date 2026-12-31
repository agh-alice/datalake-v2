# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 8d2820c7084123fb537934ef8c14a358ebea7f15
helm template datalake-orchestration . --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
