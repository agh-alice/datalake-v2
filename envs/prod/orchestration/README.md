# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone https://github.com/agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 464cbcb4b2a6cf9723e43a274c72116b5481e665
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --values ./envs/prod/orchestration/values-kind.yaml --include-crds
```
