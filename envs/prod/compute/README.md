# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 72de904bd6412a1847bd6e00e4a35da53eae05c4
helm template datalake-compute . --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
