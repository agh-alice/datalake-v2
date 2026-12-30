# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 5aa5a5173feb25d15bddd52fced23e95f52e1957
helm template datalake-orchestration . --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
