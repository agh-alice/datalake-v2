# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout c6cb0f42cff011649ed78a06a1f6b176c8c4e6a6
helm template . --name-template datalake-storage --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
