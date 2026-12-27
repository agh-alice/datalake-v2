# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 3002427480297fb010d881ca7ed2dbf89b678034
helm template datalake-compute . --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
