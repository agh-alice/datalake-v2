# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 76cf9f75722617d2cc55d7cbce55626ed34ff4e3
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
