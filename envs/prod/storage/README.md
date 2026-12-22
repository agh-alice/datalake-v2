# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 9d893548858c2123bb9c9d5ecc5036bceceb24ef
helm template . --name-template datalake-storage --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
