# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout c0c6bea84bc8f24b0ff504d774e17312233c3250
helm template datalake-orchestration . --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
