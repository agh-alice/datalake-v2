# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 8f91e4f85dfabd2bb993979c2db1d36a1d9150ca
helm template datalake-compute . --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
